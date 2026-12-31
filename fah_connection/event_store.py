#!/usr/bin/env python3
"""Нормализация событий и идемпотентный append в JSONL event-store.

Контракт записи — ``fah-event/v1`` (тот же маркер, что у ``scripts/event_store.py``
ядра): whitelist полей, ``id``/``run_id`` продюсера либо канонический id.
Машиночитаемое зеркало контракта — ``event_store.schema.json`` рядом с файлом.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import stat
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

# Версия контракта события: тот же маркер, что пишет scripts/event_store.py ядра.
# Схема-зеркало для внешних инструментов: fah_connection/event_store.schema.json.
SCHEMA = "fah-event/v1"
# Поля сохранённого события (whitelist контракта fah-event/v1).
EVENT_FIELDS = (
    "schema",
    "id",
    "run_id",
    "type",
    "title",
    "detail",
    "url",
    "source",
    "received_at",
)
# Поля, из которых выводится канонический id события без id/run_id.
_IDENTITY_FIELDS = ("type", "title", "detail", "url", "source")
# Поля legacy-записи для стабильного производного ключа дедупа (run_id+event+ts).
_LEGACY_IDENTITY_FIELDS = ("run_id", "type", "title", "detail", "url", "source", "received_at")
# Свободный текст события, который редактируется; schema/received_at/run_id —
# служебные поля контракта и не редактируются.
_REDACTED_EVENT_FIELDS = ("type", "title", "detail", "url", "source", "id")
# Секреты в свободном тексте: значения известных секретов и типовые паттерны.
_SECRET_QUERY = re.compile(
    r"(?i)([?&](?:api[_-]?key|apikey|access[_-]?token|token|secret|password|key)=)"
    r"[^&#\s]+"
)
_BEARER = re.compile(r"(?i)\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}")
# received_at: строгий ISO-8601 UTC с суффиксом Z (та же форма в schema-зеркале).
_RECEIVED_AT = re.compile(
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z$"
)
_DECIMAL_INTEGER = re.compile(r"^[0-9]+$")

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE_PATH = ROOT / "data" / "events.jsonl"
# Store — append-only JSONL в checkout; читается не больше limit+1 байт до
# разбора (4 MiB как fah-core scripts.common.MAX_JSON_BYTES / chronicle
# MAX_TREE_FILE_BYTES), чтобы гигантский/подменённый store не съел память.
MAX_STORE_BYTES = 4 * 1024 * 1024
_READ_CHUNK_BYTES = 1024 * 1024


class EventStoreError(RuntimeError):
    """Ошибка чтения или записи event-store."""


class EventValidationError(ValueError):
    """Payload не соответствует контракту harness-event."""


@dataclass(frozen=True)
class AppendResult:
    """Результат append: stored event и признак новой записи."""

    event: dict[str, Any]
    appended: bool


def default_store_path() -> Path:
    """Путь можно переопределить для тестов и отдельного runtime."""

    return Path(os.environ.get("FAH_EVENT_STORE", str(DEFAULT_STORE_PATH)))


def _validate_utf8_text(value: str, field: str) -> str:
    """Отклонить строку с lone-surrogate (не кодируется в UTF-8, fail-closed)."""

    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise EventValidationError(
            f"{field} contains text that cannot be encoded as UTF-8"
        ) from exc
    return value


def _required_text(payload: Mapping[str, Any], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError(f"{field} must be a non-empty string")
    return _validate_utf8_text(value.strip(), field)


def _optional_text(payload: Mapping[str, Any], field: str, default: str = "") -> str:
    value = payload.get(field, default)
    if value is None:
        value = ""
    if not isinstance(value, str):
        raise EventValidationError(f"{field} must be a string")
    return _validate_utf8_text(value.strip(), field)


def _optional_identifier(payload: Mapping[str, Any], field: str) -> str | None:
    value = payload.get(field)
    if value is None or value == "":
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise EventValidationError(f"{field} must be a string or integer")
    normalized = str(value).strip()
    if not normalized:
        return None
    return _validate_utf8_text(normalized, field)


def _positive_integer(payload: Mapping[str, Any], field: str) -> str | None:
    """run_id по канону: положительное целое (number или decimal string → int).

    Одно правило для кода, схемы и README: ``"abc"``, дробное, отрицательное,
    ноль и bool отклоняются; значение приводится к канонической десятичной
    строке без ведущих нулей.
    """

    value = payload.get(field)
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise EventValidationError(f"{field} must be a positive integer")
    if isinstance(value, int):
        number = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if not _DECIMAL_INTEGER.fullmatch(text):
            raise EventValidationError(f"{field} must be a positive integer")
        try:
            number = int(text)
        except ValueError as exc:
            # Слишком длинная десятичная строка: int() кидает сырой ValueError
            # (лимит 4300 цифр) мимо EventValidationError — fail-closed.
            raise EventValidationError(f"{field} must be a positive integer") from exc
    else:
        raise EventValidationError(f"{field} must be a positive integer")
    if number <= 0:
        raise EventValidationError(f"{field} must be a positive integer")
    return str(number)


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _validate_received_at(value: Any) -> str:
    """Строгий ISO-8601 UTC ``…Z``: форма и реальная дата/время."""

    text = str(value).strip()
    if not _RECEIVED_AT.fullmatch(text):
        raise EventValidationError("received_at must be ISO-8601 UTC ending with Z")
    base, _, _fraction = text[:-1].partition(".")
    try:
        datetime.strptime(base, "%Y-%m-%dT%H:%M:%S")
    except ValueError as exc:
        raise EventValidationError("received_at is not a valid UTC timestamp") from exc
    return text


def redact_text(value: str, secret_values: Iterable[str] = ()) -> str:
    """Удалить известные значения секретов и типовые токены из текста."""
    text = str(value)
    for secret in sorted({str(item) for item in secret_values if str(item)}, key=len, reverse=True):
        text = text.replace(secret, "***")
    text = _SECRET_QUERY.sub(r"\1***", text)
    return _BEARER.sub(r"\1***", text)


def _canonical_json(fields: Iterable[str], event: Mapping[str, Any]) -> str:
    return json.dumps(
        {key: event.get(key) for key in fields},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def _digest(fields: Iterable[str], event: Mapping[str, Any]) -> str:
    try:
        encoded = _canonical_json(fields, event).encode("utf-8")
    except UnicodeEncodeError as exc:
        # Lone-surrogate в legacy-строке/прямом вызове event_identity: не трассировка.
        raise EventValidationError(
            "event contains text that cannot be encoded as UTF-8"
        ) from exc
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def _legacy_identity(event: Mapping[str, Any]) -> str:
    """Стабильный производный ключ legacy-записи без id: run_id+event+ts+payload."""

    return _digest(_LEGACY_IDENTITY_FIELDS, event)


def _content_identity(event: Mapping[str, Any]) -> str:
    """Ключ содержимого события без id/run_id/received_at (канонический sha256)."""

    return _digest(_IDENTITY_FIELDS, event)


def _event_id(event: Mapping[str, Any]) -> str:
    """Канонический id события (как в core event_store._event_id).

    run_id -> ``run:<run_id>:<type>``; иначе sha256 канонического JSON от
    type/title/detail/url/source (received_at не входит) для дедупа повторов.
    """

    run_id = str(event.get("run_id") or "").strip()
    if run_id:
        return f"run:{run_id}:{event.get('type', '')}"
    return _content_identity(event)


def normalize_event(
    payload: Mapping[str, Any],
    *,
    source: str = "repository_dispatch",
    received_at: str | None = None,
    secret_values: Iterable[str] = (),
) -> dict[str, Any]:
    """Возвращает только разрешённые поля; лишний payload не попадает в JSONL."""

    if not isinstance(payload, Mapping):
        raise EventValidationError("payload must be a JSON object")
    # Продюсер может не слать schema (легаси/короткий payload), но чужую
    # версию контракта принимать нельзя: иначе в store попадут несовместимые записи.
    if payload.get("schema") not in (None, SCHEMA):
        raise EventValidationError(f"schema must be {SCHEMA}")
    event: dict[str, Any] = {
        "schema": SCHEMA,
        "type": _required_text(payload, "type"),
        "title": _required_text(payload, "title"),
        "detail": _optional_text(payload, "detail"),
        "url": _optional_text(payload, "url"),
        "received_at": _validate_received_at(
            _utcnow() if received_at is None else received_at
        ),
        "source": _optional_text(payload, "source", source) or source,
    }
    producer_id = _optional_identifier(payload, "id")
    if producer_id is not None:
        event["id"] = producer_id
    run_id = _positive_integer(payload, "run_id")
    if run_id is not None:
        event["run_id"] = run_id
    # Секреты вычищаются до вывода id: в store/export не остаётся их значений.
    # Редактируется только свободный текст: служебные schema/received_at/run_id
    # не трогаем, иначе значение секрета (например, "42") ломает ISO-метку.
    for field in _REDACTED_EVENT_FIELDS:
        if isinstance(event.get(field), str):
            event[field] = redact_text(event[field], secret_values)
    # Если продюсер не прислал идентификатор, выводим канонический id сами:
    # повтор того же события (без id/run_id) дедуплицируется в store.
    event["id"] = str(event.get("id") or _event_id(event))
    return event


def event_identity(event: Mapping[str, Any]) -> tuple[str, str]:
    """Канонический event id: id, run_id+type, либо стабильный legacy-ключ.

    Legacy-записи без id не считаются одним и тем же событием только потому,
    что у них нет идентификатора: ключ выводится из run_id+event+ts+payload.
    """

    if event.get("id") not in (None, ""):
        return ("id", str(event["id"]))
    if event.get("run_id") not in (None, ""):
        return ("run_id", f"{event['run_id']}:{event.get('type', '')}")
    return ("legacy", _legacy_identity(event))


def _same_event(candidate: Mapping[str, Any], existing: Mapping[str, Any]) -> bool:
    """Одинаковое ли событие (дедуп append), включая legacy-строки без id."""

    if event_identity(candidate) == event_identity(existing):
        return True
    if existing.get("id") not in (None, ""):
        return False
    # Legacy-запись без id против нормализованной: тот же run+type. Записи с
    # разным run или разным типом остаются разными событиями.
    candidate_run = str(candidate.get("run_id") or "")
    existing_run = str(existing.get("run_id") or "")
    return bool(candidate_run) and candidate_run == existing_run and (
        candidate.get("type") == existing.get("type")
    )


def _decode_event(line: bytes, line_number: int, path: Path) -> dict[str, Any]:
    """Строка JSONL как событие; любая ошибка входа — EventStoreError."""

    try:
        text = line.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise EventStoreError(f"invalid UTF-8 at line {line_number} in {path}") from exc
    try:
        event = json.loads(text)
    except json.JSONDecodeError as exc:
        raise EventStoreError(f"invalid JSONL at line {line_number} in {path}") from exc
    except (ValueError, RecursionError) as exc:
        # int > 4300 цифр (ValueError) и глубокая вложенность (RecursionError):
        # сырые исключения json.loads не должны давать traceback вместо отказа.
        raise EventStoreError(f"invalid JSONL at line {line_number} in {path}") from exc
    if not isinstance(event, dict):
        raise EventStoreError(f"event at line {line_number} in {path} is not an object")
    try:
        # JSON-escape "\ud800" декодируется в lone-surrogate: в UTF-8 не
        # кодируется (append/дайджест упали бы), поэтому строка невалидна.
        json.dumps(event, ensure_ascii=False).encode("utf-8")
    except UnicodeEncodeError as exc:
        raise EventStoreError(
            f"invalid unicode text at line {line_number} in {path}"
        ) from exc
    if "received_at" in event:
        try:
            _validate_received_at(event["received_at"])
        except EventValidationError as exc:
            raise EventStoreError(
                f"invalid received_at at line {line_number} in {path}: {exc}"
            ) from exc
    return event


def _parse_lines(lines: Iterable[bytes], path: Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for line_number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        events.append(_decode_event(line, line_number, path))
    return events


def _parse_prefix(raw: bytes, path: Path) -> tuple[list[dict[str, Any]], int]:
    """Разобрать валидный префикс JSONL: (события, длина префикса в байтах).

    Незавершённой может быть только последняя строка (сбой посреди append, без
    завершающего newline): она не разбирается и остаётся за пределами префикса
    для recovery. Любая другая невалидная строка — ошибка store (fail-closed).
    """

    events: list[dict[str, Any]] = []
    offset = 0
    chunks = raw.split(b"\n")
    for line_number, chunk in enumerate(chunks, 1):
        is_last = line_number == len(chunks)
        next_offset = offset + len(chunk) + (0 if is_last else 1)
        if not chunk.strip():
            offset = next_offset
            continue
        try:
            event = _decode_event(chunk, line_number, path)
        except EventStoreError:
            if not is_last:
                raise
            break
        events.append(event)
        offset = next_offset
    return events, offset


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _quarantine(path: Path, tail: bytes) -> Path | None:
    """Сохранить повреждённый хвост рядом со store, чтобы данные не пропали.

    Ошибка карантина не отменяет recovery и append (тот же контракт, что у
    ``bus._quarantine_ledger``): сбой возвращает ``None``, вызывающий пишет
    предупреждение в stderr, а store всё равно чинится и дописывает событие.
    """

    quarantine = Path(str(path) + ".quarantine")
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
        with os.fdopen(fd, "ab") as handle:
            fd = -1
            handle.write(tail)
            if not tail.endswith(b"\n"):
                handle.write(b"\n")
            handle.flush()
            os.fsync(handle.fileno())
    except OSError:
        if fd >= 0:
            os.close(fd)
        return None
    return quarantine


def _read_store_bounded(fd: int, path: Path) -> bytes:
    """Прочитать store с лимитом MAX_STORE_BYTES (read не больше limit+1)."""

    chunks: list[bytes] = []
    total = 0
    while total <= MAX_STORE_BYTES:
        chunk = os.read(
            fd, min(_READ_CHUNK_BYTES, MAX_STORE_BYTES + 1 - total)
        )
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    if total > MAX_STORE_BYTES:
        raise EventStoreError(
            f"{path}: event store is larger than {MAX_STORE_BYTES} bytes (fail-closed)"
        )
    return b"".join(chunks)


def _open_store_file(path: Path, *, create: bool = False, writable: bool = False) -> int:
    """Открыть store как обычный файл, не доверяя его типу (fail-closed).

    O_NONBLOCK: открытие FIFO не виснет навсегда; fstat до чтения: FIFO/
    устройство (/dev/zero бесконечен и съедает память при чтении)/каталог
    отвергаются, как и в manifest/modules/bus-читателях. O_NOFOLLOW: symlink
    store отвергается (fail-closed), цель symlink не читается и не
    перезаписывается. Один дескриптор на всю операцию: второй flock того же
    файла в этом же процессе упал бы в self-deadlock (flock конфликтует между
    открытиями-описаниями).
    """
    flags = os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0)
    if writable:
        flags |= os.O_RDWR
    else:
        flags |= os.O_RDONLY
    if create:
        flags |= os.O_CREAT
    try:
        fd = os.open(path, flags, 0o644)
    except OSError as exc:
        raise EventStoreError(f"{path}: cannot open event store: {exc}") from exc
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise EventStoreError(
                f"{path}: event store is not a regular file (fail-closed)"
            )
    except Exception:
        os.close(fd)
        raise
    return fd


class EventStore:
    """JSONL-хранилище: читатели под LOCK_SH, append под LOCK_EX."""

    def __init__(self, path: str | os.PathLike[str] | None = None) -> None:
        self.path = Path(path) if path is not None else default_store_path()

    def read_events(self) -> list[dict[str, Any]]:
        # lexists: висячий symlink тоже должен дойти до O_NOFOLLOW-отказа, а не
        # выглядеть как отсутствующий store.
        if not os.path.lexists(self.path):
            return []
        fd = _open_store_file(self.path)
        try:
            # Читатель не должен видеть недописанную строку живого append.
            fcntl.flock(fd, fcntl.LOCK_SH)
            try:
                raw = _read_store_bounded(fd, self.path)
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
        return _parse_lines(raw.split(b"\n"), self.path)

    def append(
        self,
        payload: Mapping[str, Any],
        *,
        source: str = "repository_dispatch",
        received_at: str | None = None,
        secret_values: Iterable[str] = (),
    ) -> AppendResult:
        # Валидация выполняется до создания файла: invalid payload его не меняет.
        event = normalize_event(
            payload,
            source=source,
            received_at=received_at,
            secret_values=secret_values,
        )
        directory = self.path.parent
        directory_existed = directory.exists()
        directory.mkdir(parents=True, exist_ok=True)
        file_existed = self.path.exists()
        try:
            encoded = (
                json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                + b"\n"
            )
        except UnicodeEncodeError as exc:
            raise EventValidationError(
                "event contains text that cannot be encoded as UTF-8"
            ) from exc
        if file_existed:
            fd = _open_store_file(self.path, writable=True)
        else:
            fd = _open_store_file(self.path, create=True, writable=True)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                raw = _read_store_bounded(fd, self.path)
                events, valid_bytes = _parse_prefix(raw, self.path)
                if valid_bytes < len(raw):
                    # Хвост после сбоя писателя: карантин + truncate до последней
                    # валидной строки, чтобы следующая запись не склеилась с мусором.
                    tail = raw[valid_bytes:]
                    quarantine = _quarantine(self.path, tail)
                    os.ftruncate(fd, valid_bytes)
                    os.fsync(fd)
                    location = (
                        f"quarantined to {quarantine}"
                        if quarantine is not None
                        else "quarantine unavailable, tail dropped"
                    )
                    print(
                        f"[event-store] partial last line in {self.path}: "
                        f"{len(tail)} bytes {location}",
                        file=sys.stderr,
                    )
                    raw = raw[:valid_bytes]
                for existing in events:
                    if _same_event(event, existing):
                        return AppendResult(existing, False)
                if raw and not raw.endswith(b"\n"):
                    # Последняя строка валидна, но без разделителя: дописать его,
                    # иначе новая запись склеится с ней в одну строку.
                    os.write(fd, b"\n")
                os.lseek(fd, 0, os.SEEK_END)
                os.write(fd, encoded)
                os.fsync(fd)
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
        if not file_existed:
            _fsync_directory(directory)
        if not directory_existed:
            _fsync_directory(directory.parent)
        return AppendResult(event, True)


def append_event(
    payload: Mapping[str, Any],
    *,
    path: str | os.PathLike[str] | None = None,
    source: str = "repository_dispatch",
    secret_values: Iterable[str] = (),
) -> AppendResult:
    return EventStore(path).append(
        payload, source=source, secret_values=secret_values
    )


def read_events(path: str | os.PathLike[str] | None = None) -> list[dict[str, Any]]:
    return EventStore(path).read_events()
