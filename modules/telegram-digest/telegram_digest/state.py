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


def summary(event: Mapping[str, Any]) -> dict[str, str]:
    """Whitelist-поля события для pending, значения обрезаны и приведены к str."""
    result: dict[str, str] = {}
    for field in SUMMARY_FIELDS:
        value = event.get(field)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            result[field] = text[:MAX_FIELD_CHARS]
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


def bounded(document: Mapping[str, Any]) -> dict[str, Any]:
    """Урезать state до контрактных лимитов (pending/seen/размер файла)."""

    pending = [dict(item) for item in document.get("pending", []) if isinstance(item, dict)]
    pending = pending[-MAX_PENDING:]
    seen = {
        str(key): float(value)
        for key, value in dict(document.get("seen", {})).items()
        if str(key)
    }
    try:
        window_started = float(document.get("window_started", 0.0))
    except (TypeError, ValueError):
        window_started = 0.0
    result = {
        "version": STATE_VERSION,
        "window_started": window_started,
        "pending": pending,
        "seen": _lru(seen),
    }
    # Сначала жертвуем старейшим seen (дедуп), потом старейшим pending (доставка):
    # потерять дедуп-запись безопаснее, чем потерять недоставленное событие.
    while len(_encode(result)) > MAX_STATE_BYTES:
        if result["seen"]:
            oldest = min(result["seen"], key=result["seen"].get)
            result["seen"].pop(oldest, None)
        elif len(result["pending"]) > 1:
            result["pending"].pop(0)
        else:
            break
    return result


def _quarantine(path: Path, raw: bytes) -> Path | None:
    quarantine = path.with_name(path.name + ".corrupt")
    try:
        with quarantine.open("ab") as handle:
            handle.write(raw)
            if raw and not raw.endswith(b"\n"):
                handle.write(b"\n")
            handle.flush()
            os.fsync(handle.fileno())
    except OSError:
        return None
    return quarantine


def _parse(raw: bytes, path: Path, now: float) -> dict[str, Any]:
    """Разобрать state; битый/чужой документ - карантин и чистое состояние."""
    if not raw.strip():
        return empty_state(now)
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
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
    except (TypeError, ValueError):
        window_started = now
    pending: list[dict[str, str]] = []
    raw_pending = document.get("pending")
    if isinstance(raw_pending, list):
        for item in raw_pending:
            if not isinstance(item, dict):
                continue
            clean = {
                str(key): str(value)[:MAX_FIELD_CHARS]
                for key, value in item.items()
                if key in SUMMARY_FIELDS and value is not None
            }
            if clean:
                pending.append(clean)
    seen: dict[str, float] = {}
    raw_seen = document.get("seen")
    if isinstance(raw_seen, dict):
        for key, value in raw_seen.items():
            if not isinstance(key, str) or not key:
                continue
            try:
                seen[key] = float(value)
            except (TypeError, ValueError):
                seen[key] = now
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
        path.parent.mkdir(parents=True, exist_ok=True)
        handle = path.open("a+b")
    except OSError as exc:
        raise StateError(f"state unavailable: {exc.__class__.__name__}") from exc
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
