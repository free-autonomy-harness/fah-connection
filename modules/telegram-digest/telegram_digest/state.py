#!/usr/bin/env python3
"""Состояние telegram-digest: JSON-файл под flock, дедуп по id и окно дайджеста.

Файл лежит в ``$TMPDIR/fah-telegram-digest/state-<sha256(chat_id)[:16]>.json``:
в имени только хэш, сам chat id на диск не попадает. Формат::

    {"version": 1, "window_started": <epoch>, "pending": [<summary>...],
     "seen": {"<event id>": <epoch>}}

``pending`` хранит только whitelist-поля события и ограничен 50 записями,
``seen`` - LRU на 200 id, весь файл - 64 KiB. Повреждённый файл карантинится
в ``….json.corrupt`` и состояние начинается с чистого (как delivery-ledger
шины): битый state не должен блокировать доставку навсегда.
"""
from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import stat
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Mapping

STATE_VERSION = 1
STATE_DIR_NAME = "fah-telegram-digest"
MAX_PENDING = 50
MAX_SEEN = 200
MAX_STATE_BYTES = 64 * 1024
MAX_FIELD_CHARS = 500
# Пол при сжатии единственного pending: ниже него поля не режем, элемент
# выбрасывается целиком (см. bounded).
MIN_FIELD_CHARS = 32
LOCK_TIMEOUT_SECONDS = 5.0
LOCK_BACKOFF_SECONDS = 0.01
# Whitelist полей события: всё остальное в state не попадает.
SUMMARY_FIELDS = ("id", "type", "title", "detail", "url", "source", "received_at")


class StateError(RuntimeError):
    """Состояние недоступно (lock/каталог/запись): событие пропускается."""


def state_dir() -> Path:
    return Path(os.environ.get("TMPDIR") or "/tmp") / STATE_DIR_NAME


def state_path(chat_id: str, directory: Path | None = None) -> Path:
    """Путь state-файла: в имени только sha256(chat_id)[:16], не сам chat id."""
    digest = hashlib.sha256(str(chat_id).encode("utf-8")).hexdigest()[:16]
    return (directory or state_dir()) / f"state-{digest}.json"


def short_id(value: Any) -> str:
    """Стабильный id не длиннее MAX_FIELD_CHARS: длинные id заменяются sha256.

    id события приходит из шины и по длине не ограничен; в state и в ключе
    дедупа он должен подчиняться тому же лимиту, что и остальные поля, иначе
    один pending обходит инвариант файла ≤64 KiB.
    """
    text = str(value)
    if len(text) <= MAX_FIELD_CHARS:
        return text
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return f"sha256:{digest}"[:MAX_FIELD_CHARS]


def summary(event: Mapping[str, Any]) -> dict[str, str]:
    """Whitelist-поля события для pending, значения обрезаны и приведены к str."""
    result: dict[str, str] = {}
    for field in SUMMARY_FIELDS:
        value = event.get(field)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            result[field] = short_id(text) if field == "id" else text[:MAX_FIELD_CHARS]
    return result


def empty_state(now: float) -> dict[str, Any]:
    return {
        "version": STATE_VERSION,
        "window_started": float(now),
        "pending": [],
        "seen": {},
    }


def _encode(document: Mapping[str, Any]) -> bytes:
    return (
        json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode("utf-8")


def _lru(seen: Mapping[str, float]) -> dict[str, float]:
    newest = sorted(seen.items(), key=lambda item: item[1])[-MAX_SEEN:]
    return {key: value for key, value in newest}


def _bounded_item(item: Mapping[str, Any]) -> dict[str, str]:
    """Whitelist-поля одной pending-записи в пределах MAX_FIELD_CHARS."""
    clean: dict[str, str] = {}
    for key, value in item.items():
        if key not in SUMMARY_FIELDS or value is None:
            continue
        text = str(value)
        clean[str(key)] = short_id(text) if key == "id" else text[:MAX_FIELD_CHARS]
    return clean


def _bounded_seen(seen: Mapping[str, Any]) -> dict[str, float]:
    """Нормализовать ключи дедупа (короткие id) и оставить LRU-хвост."""
    normalized: dict[str, float] = {}
    for key, value in seen.items():
        text = short_id(key)
        if not text:
            continue
        try:
            stamp = float(value)
        except (TypeError, ValueError, OverflowError):
            stamp = 0.0
        normalized[text] = max(normalized.get(text, stamp), stamp)
    return _lru(normalized)


def bounded(document: Mapping[str, Any]) -> dict[str, Any]:
    """Урезать state до контрактных лимитов (pending/seen/размер файла).

    Инвариант: результат всегда кодируется в ≤ MAX_STATE_BYTES. Поэтому при
    единственном pending цикл не останавливается: сначала сжимаются его поля,
    и только если сжать нечего - запись выбрасывается (пустой документ заведомо
    меньше лимита).
    """

    pending = [
        _bounded_item(item) for item in document.get("pending", []) if isinstance(item, dict)
    ]
    pending = [item for item in pending if item][-MAX_PENDING:]
    try:
        window_started = float(document.get("window_started", 0.0))
    except (TypeError, ValueError, OverflowError):
        window_started = 0.0
    result = {
        "version": STATE_VERSION,
        "window_started": window_started,
        "pending": pending,
        "seen": _bounded_seen(document.get("seen", {})),
    }
    # Сначала жертвуем старейшим seen (дедуп), потом старейшим pending (доставка):
    # потерять дедуп-запись безопаснее, чем потерять недоставленное событие.
    while len(_encode(result)) > MAX_STATE_BYTES:
        if result["seen"]:
            oldest = min(result["seen"], key=result["seen"].get)
            result["seen"].pop(oldest, None)
        elif len(result["pending"]) > 1:
            result["pending"].pop(0)
        elif result["pending"]:
            item = result["pending"][0]
            field = max(item, key=lambda name: len(item[name]))
            if len(item[field]) > MIN_FIELD_CHARS:
                item[field] = item[field][: max(MIN_FIELD_CHARS, len(item[field]) // 2)]
            else:
                result["pending"].pop(0)
        else:
            break
    return result


def _quarantine(path: Path, raw: bytes) -> Path | None:
    quarantine = path.with_name(path.name + ".corrupt")
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(quarantine, flags, 0o600)
    except OSError:
        return None
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "ab") as handle:
            fd = -1
            handle.write(raw)
            if raw and not raw.endswith(b"\n"):
                handle.write(b"\n")
            handle.flush()
            os.fsync(handle.fileno())
    except OSError:
        if fd >= 0:
            os.close(fd)
        return None
    return quarantine


def _parse(raw: bytes, path: Path, now: float) -> dict[str, Any]:
    """Разобрать state; битый/чужой документ - карантин и чистое состояние."""
    if not raw.strip():
        return empty_state(now)
    try:
        document = json.loads(raw.decode("utf-8"))
    except (ValueError, RecursionError, UnicodeDecodeError, json.JSONDecodeError):
        # int > 4300 цифр кидает сырой ValueError, глубокая вложенность -
        # RecursionError; оба должны вести в карантин, а не ронять consume.
        document = None
    if not isinstance(document, dict) or document.get("version") != STATE_VERSION:
        location = _quarantine(path, raw)
        print(
            "[telegram-digest] state corrupted"
            + (f" (quarantined to {location.name})" if location else "")
            + " - starting fresh",
            file=sys.stderr,
        )
        return empty_state(now)
    try:
        window_started = float(document.get("window_started", now))
    except (TypeError, ValueError, OverflowError):
        window_started = now
    pending: list[dict[str, str]] = []
    raw_pending = document.get("pending")
    if isinstance(raw_pending, list):
        for item in raw_pending:
            if not isinstance(item, dict):
                continue
            clean = _bounded_item(item)
            if clean:
                pending.append(clean)
    seen: dict[str, float] = {}
    raw_seen = document.get("seen")
    if isinstance(raw_seen, dict):
        for key, value in raw_seen.items():
            text = short_id(key)
            if not text:
                continue
            try:
                stamp = float(value)
            except (TypeError, ValueError, OverflowError):
                stamp = now
            seen[text] = max(seen.get(text, stamp), stamp)
    return {
        "version": STATE_VERSION,
        "window_started": window_started,
        "pending": pending[-MAX_PENDING:],
        "seen": _lru(seen),
    }


def _acquire(fd: int) -> None:
    """Ограниченное ожидание LOCK_EX с backoff вместо бесконечной блокировки."""
    deadline = time.monotonic() + LOCK_TIMEOUT_SECONDS
    step = LOCK_BACKOFF_SECONDS
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN):
                raise StateError(f"flock failed: {exc.__class__.__name__}") from exc
            if time.monotonic() >= deadline:
                raise StateError("state lock timeout") from exc
            time.sleep(step)
            step = min(step * 2, 0.05)


def _save(handle: Any, document: Mapping[str, Any]) -> None:
    payload = _encode(bounded(document))
    handle.seek(0)
    handle.truncate()
    handle.write(payload)
    handle.flush()
    os.fsync(handle.fileno())


def _prepare_state_dir(parent: Path) -> None:
    """Каталог state только наш, не symlink, режим 0o700 (fail-closed)."""
    try:
        info = os.lstat(parent)
    except FileNotFoundError:
        try:
            parent.mkdir(parents=True, mode=0o700)
        except FileExistsError:
            pass
        except OSError as exc:
            raise StateError(f"state unavailable: {exc.__class__.__name__}") from exc
        try:
            info = os.lstat(parent)
        except OSError as exc:
            raise StateError(f"state unavailable: {exc.__class__.__name__}") from exc
    except OSError as exc:
        raise StateError(f"state unavailable: {exc.__class__.__name__}") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise StateError("state unavailable: unsafe state directory")
    if info.st_uid != os.getuid():
        raise StateError("state unavailable: foreign state directory")
    try:
        os.chmod(parent, 0o700)
    except OSError as exc:
        raise StateError(f"state unavailable: {exc.__class__.__name__}") from exc


@contextmanager
def locked(
    chat_id: str, *, now: float, directory: Path | None = None
) -> Iterator[dict[str, Any]]:
    """Эксклюзивный доступ к state на время обработки одного события.

    Изменения сохраняются при выходе из блока (в т.ч. при ``return False`` из-за
    неудачной отправки: pending должен пережить процесс). Ошибки диска/lock
    поднимаются как :class:`StateError`, вызывающий код пропускает событие.
    """
    path = state_path(chat_id, directory)
    try:
        _prepare_state_dir(path.parent)
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags, 0o600)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise StateError("state unavailable: symlink refused") from exc
        raise StateError(f"state unavailable: {exc.__class__.__name__}") from exc
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise StateError("state unavailable: not a regular file")
        os.fchmod(fd, 0o600)
        handle = os.fdopen(fd, "r+b")
        fd = -1
    except OSError as exc:
        raise StateError(f"state unavailable: {exc.__class__.__name__}") from exc
    finally:
        if fd >= 0:
            os.close(fd)
    locked_fd = False
    try:
        _acquire(handle.fileno())
        locked_fd = True
        handle.seek(0)
        document = _parse(handle.read(), path, now)
        yield document
        try:
            _save(handle, document)
        except OSError as exc:
            raise StateError(f"state not persisted: {exc.__class__.__name__}") from exc
    finally:
        try:
            if locked_fd:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()
