#!/usr/bin/env python3
"""Event bus: сначала durable JSONL append, затем чтение и независимые consumers."""
from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import json
import os
import stat
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

READ_BACK_ATTEMPTS = 3
READ_BACK_BACKOFF_SECONDS = 0.02
LEDGER_LOCK_TIMEOUT_SECONDS = 5.0
LEDGER_LOCK_BACKOFF_SECONDS = 0.01
# Delivery-ledger читается с лимитом (1 MiB, как durable_store.MAX_LEDGER_BYTES
# и gitleaks_scan.MAX_META_BYTES): гигантский ledger не съедает память.
MAX_LEDGER_BYTES = 1024 * 1024
MAX_EVENT_FILE_BYTES = 1024 * 1024

from . import executor
from .event_store import (
    AppendResult,
    EventStore,
    EventStoreError,
    EventValidationError,
    default_store_path,
    event_identity,
    normalize_event,
    redact_text,
)
from .modules import (
    ModuleRegistry,
    ModuleResult,
    RegistryValidationError,
    default_registry_path,
    secret_values_from_env,
)


def _utcnow() -> str:
    now = datetime.now(timezone.utc)
    return f"{now.strftime('%Y-%m-%dT%H:%M:%S')}.{now.microsecond // 1000:03d}Z"


@dataclass(frozen=True)
class AckRecord:
    """Явный ack модуля: успешная доставка (exit 0) пишется в ack-журнал."""

    identity: tuple[str, str]
    module: str
    status: str
    ack: bool
    duplicate: bool
    at: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "identity": list(self.identity),
            "module": self.module,
            "status": self.status,
            "ack": self.ack,
            "duplicate": self.duplicate,
            "at": self.at,
        }


def _sleep(seconds: float) -> None:
    """Единственная точка сна шины: тесты подменяют её, а не глобальный time."""

    time.sleep(seconds)


@dataclass(frozen=True)
class PublishResult:
    append: AppendResult
    modules: tuple[ModuleResult, ...]
    acks: tuple[AckRecord, ...] = ()


def default_ack_log_path(store_path: str | os.PathLike[str]) -> Path:
    """Ack-журнал рядом с store; FAH_ACK_LOG переопределяет путь."""

    override = os.environ.get("FAH_ACK_LOG", "").strip()
    return Path(override) if override else Path(str(store_path) + ".acks.jsonl")


class EventBus:
    """Шина не зависит от доступности отдельных модулей и реестра."""

    def __init__(
        self,
        store: EventStore | None = None,
        registry: ModuleRegistry | None = None,
        *,
        registry_path: str | os.PathLike[str] | None = None,
        ack_log_path: str | os.PathLike[str] | None = None,
    ) -> None:
        self.store = store or EventStore()
        self.registry = registry
        self.registry_path = Path(registry_path) if registry_path is not None else default_registry_path()
        self.ack_log_path = (
            Path(ack_log_path) if ack_log_path is not None else default_ack_log_path(self.store.path)
        )

    def _stored_event(self, appended: dict[str, Any]) -> dict[str, Any]:
        """Потребители получают объект, прочитанный обратно из event-store."""

        last_os_error: OSError | None = None
        events: list[dict[str, Any]] = []
        attempts = max(1, READ_BACK_ATTEMPTS)
        for attempt in range(attempts):
            try:
                events = self.store.read_events()
                last_os_error = None
                break
            except OSError as exc:
                last_os_error = exc
                if attempt + 1 < attempts:
                    _sleep(READ_BACK_BACKOFF_SECONDS * (2**attempt))
        if last_os_error is not None:
            raise EventStoreError(
                f"read-back failed after {attempts} attempts: "
                f"{last_os_error.__class__.__name__}: {last_os_error}"
            ) from last_os_error
        identity = event_identity(appended)
        if identity is not None:
            for event in reversed(events):
                if event_identity(event) == identity:
                    return event
        else:
            for event in reversed(events):
                if event == appended:
                    return event
        raise EventStoreError("appended event cannot be read back")

    def _load_registry(self) -> ModuleRegistry | None:
        if self.registry is not None:
            return self.registry
        try:
            self.registry = ModuleRegistry.load(self.registry_path)
        except (OSError, RegistryValidationError) as exc:
            print(
                f"[bus] registry invalid ({self.registry_path}): {exc}",
                file=sys.stderr,
            )
            return None
        for failure in self.registry.failures:
            print(
                f"[bus] module {failure.name!r} unavailable: "
                f"external source {failure.repo}@{failure.sha[:12]} "
                f"({failure.reason}); it will not run and is not replaced",
                file=sys.stderr,
            )
        return self.registry

    @staticmethod
    def _secret_values(registry: ModuleRegistry | None) -> tuple[str, ...]:
        """Значения required_secrets из окружения шины: для redaction в store."""

        return secret_values_from_env(registry)

    def publish(self, payload: Mapping[str, Any]) -> PublishResult:
        # Реестр читается до append только чтобы знать имена секретов для
        # redaction; запись в store всё равно выполняется до вызова модулей.
        registry = self._load_registry()
        append = self.store.append(payload, secret_values=self._secret_values(registry))
        try:
            modules, acks = self._deliver(append, registry)
        except Exception as exc:  # noqa: BLE001 - после durable append наружу ничего не бросаем
            print(
                f"[bus] delivery failed after append: {exc.__class__.__name__}",
                file=sys.stderr,
            )
            modules, acks = (ModuleResult("registry", "error"),), ()
        return PublishResult(append, modules, acks)

    def _deliver(
        self, append: AppendResult, registry: ModuleRegistry | None
    ) -> tuple[tuple[ModuleResult, ...], tuple[AckRecord, ...]]:
        if append.appended:
            try:
                stored = self._stored_event(append.event)
            except (EventStoreError, OSError) as exc:
                # Append уже durable: сбой read-back не отменяет доставку.
                stored = dict(append.event)
                print(
                    f"[bus] read-back after append failed ({exc.__class__.__name__}: {exc}): "
                    "dispatching appended event",
                    file=sys.stderr,
                )
        else:
            # Дубликат: append.event уже прочитан из store под lock.
            stored = dict(append.event)
            # identity (id/run_id) приходит из payload продюсера: сырым его не
            # печатаем — секрет-паттерны вычищаются тем же хелпером, что и в store.
            print(
                f"[bus] duplicate event {redact_text(str(event_identity(stored)), self._secret_values(registry))}: "
                "delivering to modules without success",
                file=sys.stderr,
            )
        identity = event_identity(stored)
        duplicate = not append.appended
        with self._delivery_ledger(stored) as received:
            delivered = tuple(
                name for name, status in received.items() if status == "delivered"
            )
            results = self._dispatch(registry, stored, delivered)
            acks: list[AckRecord] = []
            for result in results:
                received[result.module] = result.status
                if result.module in delivered:
                    # Ack уже записан в прошлой доставке: журнал не дублируем.
                    continue
                if result.status == "timeout":
                    print(
                        f"[bus] module {result.module!r}: timeout after "
                        f"{executor.DISPATCH_TIMEOUT_SECONDS:g}s, process killed",
                        file=sys.stderr,
                    )
                acks.append(
                    AckRecord(
                        identity=identity,
                        module=result.module,
                        status=result.status,
                        ack=result.status == "delivered",
                        duplicate=duplicate,
                        at=_utcnow(),
                    )
                )
            self._append_acks(acks)
        return tuple(results), tuple(acks)

    def _append_acks(self, acks: Sequence[AckRecord]) -> None:
        """Append-only ack-журнал; сбой журнала не отменяет доставку."""
        if not acks:
            return
        fd = -1
        try:
            self.ack_log_path.parent.mkdir(parents=True, exist_ok=True)
            flags = (
                os.O_WRONLY
                | os.O_CREAT
                | os.O_APPEND
                | getattr(os, "O_NONBLOCK", 0)
                | getattr(os, "O_NOFOLLOW", 0)
            )
            fd = os.open(self.ack_log_path, flags, 0o644)
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise OSError("ack log is not a regular file (fail-closed)")
            with os.fdopen(fd, "a", encoding="utf-8") as handle:
                fd = -1
                for ack in acks:
                    handle.write(
                        json.dumps(ack.as_dict(), ensure_ascii=False, sort_keys=True) + "\n"
                    )
                handle.flush()
                os.fsync(handle.fileno())
        except OSError as exc:
            print(
                f"[bus] ack log unavailable ({self.ack_log_path}): "
                f"{exc.__class__.__name__}: {exc}",
                file=sys.stderr,
            )
        finally:
            if fd >= 0:
                os.close(fd)

    @staticmethod
    def _dispatch(
        registry: ModuleRegistry | None,
        event: Mapping[str, Any],
        delivered: tuple[str, ...] = (),
    ) -> list[ModuleResult]:
        if registry is None:
            return [ModuleResult("registry", "invalid")]
        try:
            return registry.dispatch(event, delivered=delivered)
        except (Exception, SystemExit):
            # Последний барьер для ошибки самого dispatcher, а не рабочего кода модуля.
            return [ModuleResult("registry", "error")]

    # --- delivery-ledger: какие модули уже получили success -----------------

    def _ledger_path(self, event: Mapping[str, Any]) -> Path | None:
        identity = event_identity(event)
        if identity is None:
            return None
        digest = hashlib.sha256(
            json.dumps(list(identity), ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        return Path(str(self.store.path) + ".delivery") / f"{digest}.json"

    @staticmethod
    def _acquire_flock_ex(
        fd: int,
        *,
        timeout: float | None = None,
        backoff: float | None = None,
    ) -> None:
        """Ограниченное ожидание LOCK_EX с backoff вместо бесконечной блокировки."""

        wait_timeout = LEDGER_LOCK_TIMEOUT_SECONDS if timeout is None else timeout
        step = max(0.001, LEDGER_LOCK_BACKOFF_SECONDS if backoff is None else backoff)
        deadline = time.monotonic() + max(0.0, wait_timeout)
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"timed out waiting for delivery ledger lock after {wait_timeout:.2f}s"
                    ) from exc
                _sleep(min(step, remaining))
                step = min(step * 2, 0.05)

    @staticmethod
    def _quarantine_ledger(path: Path, raw: bytes) -> Path | None:
        """Сохранить повреждённый ledger рядом и вернуть путь карантина."""

        quarantine = Path(f"{path}.corrupt")
        flags = (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_APPEND
            | getattr(os, "O_NONBLOCK", 0)
            | getattr(os, "O_NOFOLLOW", 0)
        )
        try:
            fd = os.open(quarantine, flags, 0o644)
        except OSError:
            return None
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                os.close(fd)
                fd = -1
                return None
            with os.fdopen(fd, "ab") as qhandle:
                fd = -1
                qhandle.write(raw)
                if raw and not raw.endswith(b"\n"):
                    qhandle.write(b"\n")
                qhandle.flush()
                os.fsync(qhandle.fileno())
        except OSError:
            if fd >= 0:
                os.close(fd)
            return None
        return quarantine

    @contextmanager
    def _delivery_ledger(self, event: Mapping[str, Any]) -> Iterator[dict[str, str]]:
        """Side-файл ``received_by`` под flock: успешная доставка не повторяется.

        Ошибка ledger не отменяет доставку: событие уходит всем модулям, как и
        без ledger (худший случай — повторная доставка при дубликате).
        """

        identity = event_identity(event)
        path = self._ledger_path(event)
        handle = None
        locked = False
        corrupted = False
        received: dict[str, str] = {}
        if path is not None:
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                flags = (
                    os.O_RDWR
                    | os.O_CREAT
                    | getattr(os, "O_NONBLOCK", 0)
                    | getattr(os, "O_NOFOLLOW", 0)
                )
                fd = os.open(path, flags, 0o644)
                try:
                    if not stat.S_ISREG(os.fstat(fd).st_mode):
                        raise OSError("delivery ledger is not a regular file (fail-closed)")
                    handle = os.fdopen(fd, "r+b")
                except Exception:
                    os.close(fd)
                    raise
                self._acquire_flock_ex(handle.fileno())
                locked = True
                handle.seek(0)
                raw = handle.read(MAX_LEDGER_BYTES + 1)
                if len(raw) > MAX_LEDGER_BYTES:
                    raise OSError(
                        f"delivery ledger {path.name} is larger than "
                        f"{MAX_LEDGER_BYTES} bytes (fail-closed)"
                    )
                if raw.strip():
                    try:
                        document = json.loads(raw.decode("utf-8"))
                    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
                        corrupted = True
                        quarantine = self._quarantine_ledger(path, raw)
                        location = f" (quarantined to {quarantine})" if quarantine else ""
                        print(
                            f"[bus] delivery ledger corrupted: {exc.__class__.__name__}{location}",
                            file=sys.stderr,
                        )
                        document = {}
                    recorded = document.get("received_by") if isinstance(document, dict) else None
                    if isinstance(recorded, dict):
                        received = {str(name): str(status) for name, status in recorded.items()}
            except (OSError, TimeoutError) as exc:
                print(
                    f"[bus] delivery ledger unavailable: {exc.__class__.__name__}: {exc}",
                    file=sys.stderr,
                )
                if handle is not None:
                    if locked:
                        try:
                            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                        except OSError:
                            pass
                        locked = False
                    handle.close()
                    handle = None
        snapshot = dict(received)
        try:
            yield received
        finally:
            if handle is not None:
                try:
                    if received != snapshot or corrupted:
                        handle.seek(0)
                        handle.truncate()
                        payload = (
                            json.dumps(
                                {
                                    "identity": list(identity or ()),
                                    "received_by": received,
                                },
                                ensure_ascii=False,
                                sort_keys=True,
                            )
                            + "\n"
                        ).encode("utf-8")
                        handle.write(payload)
                        handle.flush()
                        os.fsync(handle.fileno())
                except OSError as exc:
                    print(
                        f"[bus] delivery ledger not persisted: {exc.__class__.__name__}",
                        file=sys.stderr,
                    )
                finally:
                    try:
                        if locked:
                            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                    finally:
                        handle.close()

    def publish_json(self, raw: str) -> PublishResult:
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise EventValidationError("EVENT_JSON must contain valid JSON") from exc
        except RecursionError as exc:
            # Глубоко вложенный JSON: сырой RecursionError — это не 500-строчный
            # traceback, а отказ «invalid JSON» (fail-closed).
            raise EventValidationError("EVENT_JSON is nested too deeply") from exc
        except ValueError as exc:
            # int-литерал > 4300 цифр кидает сырой ValueError мимо JSONDecodeError.
            raise EventValidationError("EVENT_JSON must contain valid JSON") from exc
        if not isinstance(payload, dict):
            raise EventValidationError("EVENT_JSON must contain a JSON object")
        return self.publish(payload)


def _read_event_file(path: Path) -> bytes:
    """Прочитать файл события с лимитом ДО чтения и без блокировки на FIFO.

    O_NONBLOCK: открытие FIFO не виснет; fstat: FIFO/устройство (/dev/zero)/
    каталог отвергаются до чтения; read(limit+1): память ограничена лимитом,
    даже если файл вырос после проверки.
    """
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
    except OSError as exc:
        raise EventValidationError(f"cannot read event file {path}: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise EventValidationError(f"event path is not a file: {path}")
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            raw = handle.read(MAX_EVENT_FILE_BYTES + 1)
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > MAX_EVENT_FILE_BYTES:
        raise EventValidationError(
            f"event file {path} is larger than {MAX_EVENT_FILE_BYTES} bytes"
        )
    return raw


def _read_event_stdin() -> str:
    """Прочитать событие со stdin с тем же лимитом, что у файла события.

    Безлимитный sys.stdin.read() позволял исчерпать память одним пайпом:
    чтение ограничено MAX_EVENT_FILE_BYTES + 1 байтом, превышение —
    fail-closed отказ с фиксированным сообщением без эха содержимого.
    Валидное событие в пределах лимита возвращается байт-в-байт прежнему
    поведению; stdin как JSON-источник — UTF-8 (RFC 8259), как у файла
    события. Текстовый стрим без .buffer (подмена sys.stdin в тестах)
    читается в текстовом режиме с тем же лимитом.
    """

    def too_large() -> EventValidationError:
        return EventValidationError(
            f"event on stdin is larger than {MAX_EVENT_FILE_BYTES} bytes"
        )

    binary = getattr(sys.stdin, "buffer", None)
    if binary is None:
        text = sys.stdin.read(MAX_EVENT_FILE_BYTES + 1)
        if len(text) > MAX_EVENT_FILE_BYTES:
            raise too_large()
        return text
    raw = binary.read(MAX_EVENT_FILE_BYTES + 1)
    if len(raw) > MAX_EVENT_FILE_BYTES:
        raise too_large()
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        # Без эха содержимого: str(UnicodeDecodeError) включает байты.
        raise EventValidationError("event on stdin is not UTF-8") from None


def _read_event_source(value: str) -> str:
    """--event: путь к JSON-файлу, inline JSON-объект или '-' (stdin).

    Probe exists()/is_file() на py3.12 кидает OSError (ENAMETOOLONG на
    значение длиннее 255 байт, ELOOP и т.п.), а не возвращает False:
    любая OSError на probe трактуется как «не файл» — значение уходит в
    inline-JSON ветку или даёт «event file not found» (fail-closed,
    одинаково на 3.12 и 3.14, без traceback).
    """
    if value == "-":
        return _read_event_stdin()
    path = Path(value)
    try:
        exists = path.exists()
        is_file = exists and path.is_file()
    except OSError:
        exists, is_file = False, False
    if exists and not is_file:
        raise EventValidationError(f"event path is not a file: {path}")
    if is_file:
        raw = _read_event_file(path)
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise EventValidationError(f"event file {path} is not UTF-8: {exc}") from exc
    if value.lstrip().startswith("{"):
        return value
    raise EventValidationError(f"event file not found: {value}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m fah_connection.bus",
        description="Append an event to the event-store and dispatch it to subscribed modules",
    )
    parser.add_argument(
        "--event",
        metavar="PATH|JSON|-",
        help="event source: JSON file, inline JSON object or '-' for stdin "
        "(default: EVENT_JSON environment variable)",
    )
    parser.add_argument("--store", default=str(default_store_path()))
    parser.add_argument("--registry", default=str(default_registry_path()))
    parser.add_argument(
        "--ack-log",
        default=None,
        help="ack audit log path (default: <store>.acks.jsonl or FAH_ACK_LOG)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate the event and print it normalized; no store append, no dispatch",
    )
    args = parser.parse_args(argv)
    if args.event is not None:
        try:
            raw = _read_event_source(args.event)
        except EventValidationError as exc:
            print(f"event rejected: {exc}", file=sys.stderr)
            return 2
    else:
        raw = os.environ.get("EVENT_JSON", "").strip()
        if not raw:
            print(
                "EVENT_JSON is empty and --event is not given - nothing to do",
                file=sys.stderr,
            )
            return 0
    if args.dry_run:
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            print(f"event rejected: invalid JSON: {exc}", file=sys.stderr)
            return 2
        except (RecursionError, ValueError) as exc:
            # Глубокая вложенность / int > 4300 цифр: сырые RecursionError и
            # ValueError не должны давать traceback вместо отказа (fail-closed).
            print(f"event rejected: invalid JSON: {exc.__class__.__name__}", file=sys.stderr)
            return 2
        if not isinstance(payload, dict):
            print("event rejected: event must be a JSON object", file=sys.stderr)
            return 2
        try:
            event = normalize_event(payload)
        except EventValidationError as exc:
            print(f"event rejected: {exc}", file=sys.stderr)
            return 2
        print(json.dumps(event, ensure_ascii=False, indent=2, sort_keys=True))
        return 0
    bus = EventBus(
        EventStore(args.store),
        registry_path=args.registry,
        ack_log_path=args.ack_log,
    )
    try:
        result = bus.publish_json(raw)
    except (EventValidationError, EventStoreError, OSError) as exc:
        print(f"event rejected: {exc}", file=sys.stderr)
        return 2
    print(f"event-store: {'appended' if result.append.appended else 'duplicate'}")
    for module in result.modules:
        print(f"{module.module}: {module.status}")
    if result.acks:
        print(
            f"ack-log: {len(result.acks)} records -> {bus.ack_log_path}",
            file=sys.stderr,
        )
    failed = [
        module
        for module in result.modules
        if module.status in ("error", "timeout", "unhealthy", "invalid")
    ]
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
