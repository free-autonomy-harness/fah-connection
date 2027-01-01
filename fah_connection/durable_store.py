#!/usr/bin/env python3
"""Durable event-store для GitHub Actions: commit+push с ограниченным retry.

Выбранный вариант (issue fah-core#299): **A** — ``contents: write`` + commit-шаг
в том же репозитории, без внешних сервисов. Локальный ``EventStore`` остаётся
дефолтным хранилищем (in-memory/local JSONL); этот модуль лишь добавляет
durable-персистенцию поверх git-ветки для workflow.

Порядок (A2): commit события → доставка модулям → commit delivery-ledger.
Окно дублей: падение между commit события и доставкой повторит доставку всем
модулям; падение между доставкой и commit ledger повторит доставку модулям,
чей success не успел закоммититься. Семантика доставки — at-least-once, а не
ровно один раз.

Гарантии записи:
- событие durable только после успешного push коммита в удалённую ветку;
- при push-конфликте цикл повторяется: ``fetch origin`` → заново
  ``EventStore.append`` к свежему дереву (идемпотентность по каноническому id
  перепроверяется, локальная копия не «приклеивается» поверх чужой) → push;
- число попыток ограничено; исчерпание — ``DurableStoreError`` (падающий run),
  force-push и тихий успех запрещены;
- коммитятся только allowlist-пути, автор ``github-actions[bot]``, пустой
  коммит не создаётся, неожиданные пути в worktree = ошибка;
- повреждённый store/ledger не маскируется: ``EventStoreError``/``DurableStoreError``;
- значения секретов в данные не попадают: redaction выполняет ``EventStore``
  до append, а вывод git санитизируется от URL с credentials.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import stat
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from .event_store import (
    AppendResult,
    EventStore,
    EventStoreError,
    EventValidationError,
    event_identity,
)
from .modules import (
    ModuleRegistry,
    RegistryValidationError,
    default_registry_path,
    secret_values_from_env,
)

# Автор коммитов durable store: бот GitHub Actions, не человек.
BOT_NAME = "github-actions[bot]"
BOT_EMAIL = "41898282+github-actions[bot]@users.noreply.github.com"
DEFAULT_ATTEMPTS = 5
RETRY_BACKOFF_SECONDS = 2.0
# Лимит чтения события (stdin '-' и --event файл): как MAX_EVENT_FILE_BYTES в
# bus-эталоне; читается limit+1 байт, превышение — отказ без буферизации хвоста.
MAX_EVENT_BYTES = 1024 * 1024

# Delivery-ledger из checkout/store читается с лимитом (1 MiB, как
# gitleaks_scan.MAX_META_BYTES): гигантский/подменённый ledger не съедает память.
MAX_LEDGER_BYTES = 1024 * 1024
# Git может вывести remote URL с credentials: userinfo вырезается из логов/ошибок.
_URL_USERINFO = re.compile(r"(?i)\b(https?://)[^/@\s]+@")
# Имя записи delivery-ledger: ровно sha256(identity) + .json, как пишет bus.
# Только hex-символы и один слэш-безопасный сегмент: path traversal невозможен.
_LEDGER_NAME = re.compile(r"^[0-9a-f]{64}\.json$")


class DurableStoreError(EventStoreError):
    """Ошибка durable commit/push: fail-closed, run падает."""


def _validate_ledger_name(name: str) -> str:
    """Fail-closed проверка имени ledger-файла (защита от path traversal)."""

    if not _LEDGER_NAME.fullmatch(name):
        raise DurableStoreError(f"invalid delivery ledger name: {name!r}")
    return name


class PushRejected(Exception):
    """Push не принят (non-fast-forward/сеть): повод для следующей попытки."""


def sanitize_git_output(text: str | None) -> str:
    """Убрать credentials из вывода git перед логированием/исключением."""

    return _URL_USERINFO.sub(r"\1***@", text or "").strip()


@dataclass
class GitRepo:
    """Минимальный git-клиент для одного checkout: fetch/reset/commit/push."""

    root: Path
    remote: str = "origin"
    branch: str = "main"
    git: str = "git"

    def run(self, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        environment = dict(os.environ)
        # Никаких интерактивных запросов credentials: run в CI не должен висеть.
        environment.setdefault("GIT_TERMINAL_PROMPT", "0")
        process = subprocess.run(
            [self.git, *args],
            cwd=str(self.root),
            text=True,
            capture_output=True,
            env=environment,
        )
        if check and process.returncode != 0:
            raise DurableStoreError(
                f"git {args[0]} failed (exit {process.returncode}): "
                f"{sanitize_git_output(process.stderr or process.stdout)}"
            )
        return process

    def head(self) -> str:
        return self.run("rev-parse", "HEAD").stdout.strip()

    def sync(self) -> None:
        """Свежее удалённое дерево: локальные правки прошлой попытки отброшены.

        ``reset --hard`` вместо ``checkout -B``: он работает и от detached HEAD,
        и поверх изменённых tracked-файлов (ledger из артефакта), не теряя
        untracked-файлы. Push идёт явно ``HEAD:<branch>``, локальная ветка не нужна.
        """

        self.run("fetch", "--quiet", self.remote, self.branch)
        self.run("reset", "--quiet", "--hard", f"{self.remote}/{self.branch}")

    def changed_paths(self) -> list[str]:
        """Изменённые пути из porcelain v1 -z (untracked — поштучно, не папкой)."""

        raw = self.run(
            "status", "--porcelain", "-z", "--untracked-files=all"
        ).stdout
        chunks = raw.split("\0")
        paths: list[str] = []
        index = 0
        while index < len(chunks):
            entry = chunks[index]
            index += 1
            if not entry:
                continue
            status, path = entry[:2], entry[3:]
            paths.append(path)
            if "R" in status or "C" in status:
                # У rename/copy следом идёт исходный путь.
                index += 1
        return paths

    def commit_and_push(
        self, allowlist: Iterable[str], message: str
    ) -> str | None:
        """Закоммитить только allowlist-пути и запушить; None = нечего коммитить."""

        allowed = {Path(path).as_posix() for path in allowlist}
        changed = self.changed_paths()
        unexpected = sorted({path for path in changed if path not in allowed})
        if unexpected:
            raise DurableStoreError(
                "unexpected changes outside the commit allowlist: "
                + ", ".join(unexpected)
            )
        if not changed:
            return None
        self.run("add", "--", *sorted(set(changed)))
        self.run(
            "-c",
            f"user.name={BOT_NAME}",
            "-c",
            f"user.email={BOT_EMAIL}",
            "commit",
            "--quiet",
            "-m",
            message,
        )
        push = self.run(
            "push", "--quiet", self.remote, f"HEAD:{self.branch}", check=False
        )
        if push.returncode != 0:
            raise PushRejected(
                sanitize_git_output(push.stderr or push.stdout) or "push rejected"
            )
        return self.head()


@dataclass(frozen=True)
class DurableAppendResult:
    """Append + durable-статус: дошедшее до удалённой ветки событие."""

    append: AppendResult
    committed: bool
    attempts: int
    sha: str | None


@dataclass(frozen=True)
class LedgerCommitResult:
    """Результат durable-коммита delivery-ledger."""

    committed: bool
    attempts: int
    sha: str | None
    paths: tuple[str, ...]


class GitEventStore:
    """EventStore поверх git-ветки: append идемпотентен, push ретраится."""

    def __init__(
        self,
        repo: str | os.PathLike[str],
        store_path: str | os.PathLike[str] = "data/events.jsonl",
        *,
        branch: str = "main",
        remote: str = "origin",
        attempts: int = DEFAULT_ATTEMPTS,
        sleep: Callable[[float], None] = time.sleep,
        backoff: float = RETRY_BACKOFF_SECONDS,
    ) -> None:
        root = Path(repo).resolve()
        path = Path(store_path)
        if path.is_absolute():
            try:
                path = path.relative_to(root)
            except ValueError as exc:
                raise DurableStoreError(
                    f"store path {store_path} is outside the repository {root}"
                ) from exc
        self.repo = GitRepo(root, remote=remote, branch=branch)
        self.store_path = path.as_posix()
        self.attempts = max(1, int(attempts))
        self._sleep = sleep
        self.backoff = max(0.0, float(backoff))

    def append(
        self,
        payload: Mapping[str, Any],
        *,
        source: str = "repository_dispatch",
        received_at: str | None = None,
        secret_values: Iterable[str] = (),
    ) -> DurableAppendResult:
        last_reason = ""
        for attempt in range(1, self.attempts + 1):
            self.repo.sync()
            store = EventStore(self.repo.root / self.store_path)
            result = store.append(
                payload,
                source=source,
                received_at=received_at,
                secret_values=secret_values,
            )
            if not result.appended:
                # Чистый дубликат: дерево уже содержит событие, коммита нет.
                return DurableAppendResult(
                    result, committed=False, attempts=attempt, sha=self.repo.head()
                )
            try:
                sha = self.repo.commit_and_push(
                    [self.store_path],
                    f"event-store: append {event_identity(result.event)[1]}",
                )
            except PushRejected as exc:
                last_reason = str(exc)
                if attempt < self.attempts:
                    self._sleep(self.backoff * attempt)
                continue
            if sha is None:  # pragma: no cover - append гарантирует diff
                raise DurableStoreError("append produced no commit")
            return DurableAppendResult(
                result, committed=True, attempts=attempt, sha=sha
            )
        raise DurableStoreError(
            f"event-store push failed after {self.attempts} attempt(s): {last_reason}"
        )


class GitLedger:
    """Durable-коммит delivery-ledger: merge по identity, конфликт = fail-closed."""

    def __init__(
        self,
        repo: str | os.PathLike[str],
        ledger_dir: str | os.PathLike[str] = "data/events.jsonl.delivery",
        *,
        branch: str = "main",
        remote: str = "origin",
        attempts: int = DEFAULT_ATTEMPTS,
        sleep: Callable[[float], None] = time.sleep,
        backoff: float = RETRY_BACKOFF_SECONDS,
    ) -> None:
        self.repo = GitRepo(Path(repo).resolve(), remote=remote, branch=branch)
        self.ledger_dir = Path(ledger_dir).as_posix()
        self.attempts = max(1, int(attempts))
        self._sleep = sleep
        self.backoff = max(0.0, float(backoff))

    def _local_records(self) -> dict[str, bytes]:
        directory = self.repo.root / self.ledger_dir
        if not directory.is_dir():
            return {}
        records: dict[str, bytes] = {}
        for path in sorted(directory.glob("*.json")):
            # Fail-closed до любых побочных действий (unlink/read): чужое имя
            # нельзя ни прочитать, ни «прибрать» как пустой bus-файл.
            _validate_ledger_name(path.name)
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise DurableStoreError(
                    f"local delivery ledger {path.name} is a symlink (fail-closed)"
                )
            if not stat.S_ISREG(info.st_mode):
                continue
            if info.st_size == 0:
                # Пустой файл создаёт сам bus (open a+b без записи): данных в нём
                # нет, и в allowlist коммита он попасть не должен.
                path.unlink()
                continue
            records[path.name] = _read_ledger_file_limited(
                path, path.name, "local"
            )
        return records

    def commit(self) -> LedgerCommitResult:
        local = self._local_records()
        if not local:
            return LedgerCommitResult(False, 0, None, ())
        last_reason = ""
        for attempt in range(1, self.attempts + 1):
            self.repo.sync()
            written: list[str] = []
            for name, raw in sorted(local.items()):
                _validate_ledger_name(name)
                target = self.repo.root / self.ledger_dir / name
                target.parent.mkdir(parents=True, exist_ok=True)
                if os.path.lexists(target):
                    current = _read_ledger_file_limited(target, name, "stored")
                else:
                    current = None
                merged = merge_ledger(current, raw, name)
                if current != merged:
                    target.write_bytes(merged)
                written.append(target.relative_to(self.repo.root).as_posix())
            try:
                sha = self.repo.commit_and_push(
                    written, f"event-store: delivery ledger ({len(written)} event(s))"
                )
            except PushRejected as exc:
                last_reason = str(exc)
                if attempt < self.attempts:
                    self._sleep(self.backoff * attempt)
                continue
            return LedgerCommitResult(
                sha is not None, attempt, sha, tuple(sorted(written))
            )
        raise DurableStoreError(
            f"delivery ledger push failed after {self.attempts} attempt(s): {last_reason}"
        )


def _read_ledger_file_limited(path: Path, name: str, label: str) -> bytes:
    """Прочитать ledger из checkout/store с лимитом и без следования symlink.

    O_NONBLOCK: FIFO не виснет на open; O_NOFOLLOW + fstat(S_ISREG): symlink
    и не-файл отвергаются до чтения; read(limit+1): память ограничена
    MAX_LEDGER_BYTES даже при росте файла после stat.
    """

    flags = (
        os.O_RDONLY
        | getattr(os, "O_NONBLOCK", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise DurableStoreError(
            f"{label} delivery ledger {name} cannot be read: {exc.__class__.__name__}"
        ) from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise DurableStoreError(
                f"{label} delivery ledger {name} is not a regular file (fail-closed)"
            )
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            raw = handle.read(MAX_LEDGER_BYTES + 1)
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > MAX_LEDGER_BYTES:
        raise DurableStoreError(
            f"{label} delivery ledger {name} is larger than "
            f"{MAX_LEDGER_BYTES} bytes (fail-closed)"
        )
    return raw


def _ledger_no_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _ledger_reject_constant(value: str) -> Any:
    raise ValueError(f"non-finite JSON constant {value}")


def _parse_ledger(raw: bytes, name: str, label: str) -> tuple[list[str], dict[str, str]]:
    if len(raw) > MAX_LEDGER_BYTES:
        raise DurableStoreError(
            f"{label} delivery ledger {name} is larger than "
            f"{MAX_LEDGER_BYTES} bytes (fail-closed)"
        )
    try:
        document = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_ledger_no_duplicate_keys,
            parse_constant=_ledger_reject_constant,
        )
    except (RecursionError, ValueError) as exc:
        # Невалидный UTF-8/JSON (UnicodeDecodeError/JSONDecodeError — подклассы
        # ValueError), глубокая вложенность (RecursionError) и int > 4300 цифр
        # (ValueError) не должны выходить сырым traceback мимо DurableStoreError.
        raise DurableStoreError(
            f"{label} delivery ledger {name} is not valid JSON: {exc.__class__.__name__}"
        ) from exc
    if not isinstance(document, dict):
        raise DurableStoreError(f"{label} delivery ledger {name} is not an object")
    identity = document.get("identity")
    if not isinstance(identity, list) or len(identity) != 2:
        raise DurableStoreError(f"{label} delivery ledger {name} has invalid identity")
    received = document.get("received_by")
    if not isinstance(received, dict):
        raise DurableStoreError(f"{label} delivery ledger {name} has no received_by")
    return [str(part) for part in identity], {
        str(module): str(status) for module, status in received.items()
    }


def merge_ledger(current: bytes | None, incoming: bytes, name: str) -> bytes:
    """Слить received_by: success («delivered») не понижается, identity обязан совпасть."""

    _validate_ledger_name(name)
    if current is not None and not current.strip():
        # Пустой файл (bus открыл, но ничего не записал) не считается записью.
        current = None
    identity, received = _parse_ledger(incoming, name, "incoming")
    if current is not None:
        stored_identity, stored = _parse_ledger(current, name, "stored")
        if stored_identity != identity:
            raise DurableStoreError(
                f"delivery ledger {name} identity conflict: "
                f"{stored_identity} != {identity}"
            )
        for module, status in stored.items():
            if received.get(module) != "delivered":
                received[module] = status
    return (
        json.dumps(
            {"identity": identity, "received_by": received},
            ensure_ascii=False,
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")


def _read_stdin_limited() -> str:
    """Прочитать stdin с лимитом: 2MiB на входе не превращаются в 2MiB в памяти.

    Читается не больше MAX_EVENT_BYTES + 1 байт; превышение — отказ с
    фиксированным сообщением без эха содержимого входа.
    """

    binary = getattr(sys.stdin, "buffer", None)
    if binary is None:
        text = sys.stdin.read(MAX_EVENT_BYTES + 1)
        if len(text) > MAX_EVENT_BYTES:
            raise DurableStoreError(
                f"event input on stdin is larger than {MAX_EVENT_BYTES} bytes"
            )
        return text
    raw = binary.read(MAX_EVENT_BYTES + 1)
    if len(raw) > MAX_EVENT_BYTES:
        raise DurableStoreError(
            f"event input on stdin is larger than {MAX_EVENT_BYTES} bytes"
        )
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DurableStoreError(
            f"event input on stdin is not UTF-8: {exc.__class__.__name__}"
        ) from exc


def _read_event_file_limited(path: Path) -> str:
    """Файл события: O_NONBLOCK + fstat + S_ISREG + лимит (как bus-эталон).

    O_NONBLOCK: открытие FIFO не виснет; fstat: FIFO/устройство (/dev/zero)/
    каталог отвергаются до чтения; read(limit+1): память ограничена лимитом,
    даже если файл вырос после проверки.
    """

    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
    except OSError as exc:
        raise DurableStoreError(f"cannot read event file {path}: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise DurableStoreError(f"event path is not a file: {path}")
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            raw = handle.read(MAX_EVENT_BYTES + 1)
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > MAX_EVENT_BYTES:
        raise DurableStoreError(
            f"event file {path} is larger than {MAX_EVENT_BYTES} bytes"
        )
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DurableStoreError(
            f"event file {path} is not UTF-8: {exc.__class__.__name__}"
        ) from exc


def _read_event_source(value: str | None) -> str:
    """--event: путь к JSON-файлу, '-' (stdin) или inline JSON; иначе EVENT_JSON.

    Probe is_file() может кинуть OSError (ENAMETOOLONG/ELOOP): любая OSError
    трактуется как «не файл» — значение уходит в inline-JSON ветку или даёт
    «event file not found» (fail-closed, без traceback).
    """

    if value is None:
        return os.environ.get("EVENT_JSON", "")
    if value == "-":
        return _read_stdin_limited()
    path = Path(value)
    try:
        exists = path.exists()
        is_file = exists and path.is_file()
    except OSError:
        # py3.12: probe кидает OSError (ENAMETOOLONG/ELOOP), а не возвращает False.
        exists, is_file = False, False
    if exists and not is_file:
        raise DurableStoreError(f"event path is not a file: {path}")
    if is_file:
        return _read_event_file_limited(path)
    if value.lstrip().startswith("{"):
        return value
    raise DurableStoreError(f"event file not found: {value}")


def _emit_outputs(values: Mapping[str, Any]) -> None:
    """GitHub Actions outputs через $GITHUB_OUTPUT (иначе просто stdout).

    Файл открывается через ``with`` (дескриптор закрывается и на ошибке
    записи). OSError на открытии/записи/печати не выходит сырым traceback:
    сначала санитизируются credentials, затем DurableStoreError (fail-closed
    обрабатывается в main как у прочих сбоев шага).
    """

    lines = [f"{key}={value}" for key, value in values.items()]
    target = os.environ.get("GITHUB_OUTPUT", "").strip()
    try:
        if target:
            with open(target, "a", encoding="utf-8") as handle:
                for line in lines:
                    handle.write(line + "\n")
            return
        print("\n".join(lines))
    except OSError as exc:
        raise DurableStoreError(
            "cannot write GitHub Actions outputs: "
            f"{sanitize_git_output(str(exc))}"
        ) from exc


def _common_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--repo", default=".")
    parser.add_argument("--branch", default=os.environ.get("GITHUB_REF_NAME", "main"))
    parser.add_argument("--remote", default="origin")
    parser.add_argument("--attempts", type=int, default=DEFAULT_ATTEMPTS)


def _load_registry_quietly(path: str | os.PathLike[str]) -> ModuleRegistry | None:
    """Реестр для имён секретов (redaction); недоступен — append всё равно идёт.

    Как у шины: сбой чтения реестра не отменяет запись события, модули и
    redaction — независимые этапы. Ошибка печатается в stderr (не тихо).
    """

    try:
        return ModuleRegistry.load(path)
    except (OSError, RegistryValidationError) as exc:
        print(
            f"event-store: registry unavailable ({exc.__class__.__name__}: {exc}) "
            "- append continues without secret redaction",
            file=sys.stderr,
        )
        return None


def main(argv: list[str] | None = None) -> int:
    try:
        return _main(argv)
    except DurableStoreError as exc:
        # Сбой _emit_outputs (или подобный) не выходит сырым traceback наружу:
        # сообщение уже санитизировано, fail-closed exit код 1.
        print(f"event-store failed: {exc}", file=sys.stderr)
        return 1


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m fah_connection.durable_store",
        description="Durable event-store (commit+push) для GitHub Actions",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    append = commands.add_parser("append", help="append события и durable-коммит")
    _common_arguments(append)
    append.add_argument("--store", default="data/events.jsonl")
    append.add_argument("--registry", default=default_registry_path())
    append.add_argument(
        "--event",
        metavar="PATH|JSON|-",
        default=None,
        help="источник события (default: EVENT_JSON)",
    )

    ledger = commands.add_parser(
        "commit-ledger", help="durable-коммит delivery-ledger"
    )
    _common_arguments(ledger)
    ledger.add_argument("--ledger", default="data/events.jsonl.delivery")

    args = parser.parse_args(argv)
    if args.command == "append":
        try:
            raw = _read_event_source(args.event).strip()
        except DurableStoreError as exc:
            # Ограниченное чтение входа: отказ без эха содержимого, как invalid.
            print(f"event rejected: {exc}", file=sys.stderr)
            _emit_outputs({"status": "invalid", "attempts": 0, "sha": ""})
            return 0
        if not raw:
            print("event-store: empty event payload - nothing to do", file=sys.stderr)
            _emit_outputs({"status": "invalid", "attempts": 0, "sha": ""})
            return 0
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            print(f"event rejected: invalid JSON: {exc}", file=sys.stderr)
            _emit_outputs({"status": "invalid", "attempts": 0, "sha": ""})
            return 0
        except (RecursionError, ValueError) as exc:
            # Глубокая вложенность / int > 4300 цифр: invalid = skip, не падение.
            print(f"event rejected: invalid JSON: {exc.__class__.__name__}", file=sys.stderr)
            _emit_outputs({"status": "invalid", "attempts": 0, "sha": ""})
            return 0
        if not isinstance(payload, dict):
            print("event rejected: event must be a JSON object", file=sys.stderr)
            _emit_outputs({"status": "invalid", "attempts": 0, "sha": ""})
            return 0
        try:
            # Redaction как у шины (bus.EventBus.publish): значения
            # required_secrets вычищаются из события до записи в durable JSONL.
            secret_values = secret_values_from_env(
                _load_registry_quietly(args.registry)
            )
            result = GitEventStore(
                args.repo,
                args.store,
                branch=args.branch,
                remote=args.remote,
                attempts=args.attempts,
            ).append(payload, secret_values=secret_values)
        except EventValidationError as exc:
            # Как и у существующего коннектора: невалидный payload = skip, не падение.
            print(f"event rejected: {exc}", file=sys.stderr)
            _emit_outputs({"status": "invalid", "attempts": 0, "sha": ""})
            return 0
        except (EventStoreError, OSError, subprocess.SubprocessError) as exc:
            print(f"event-store failed: {exc}", file=sys.stderr)
            _emit_outputs({"status": "failed", "attempts": args.attempts, "sha": ""})
            return 1
        _emit_outputs(
            {
                "status": "appended" if result.append.appended else "duplicate",
                "attempts": result.attempts,
                "sha": result.sha or "",
            }
        )
        return 0

    try:
        committed = GitLedger(
            args.repo,
            args.ledger,
            branch=args.branch,
            remote=args.remote,
            attempts=args.attempts,
        ).commit()
    except (EventStoreError, OSError, subprocess.SubprocessError) as exc:
        print(f"delivery ledger failed: {exc}", file=sys.stderr)
        _emit_outputs({"status": "failed", "attempts": args.attempts, "sha": ""})
        return 1
    _emit_outputs(
        {
            "status": "committed" if committed.committed else "unchanged",
            "attempts": committed.attempts,
            "sha": committed.sha or "",
        }
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
