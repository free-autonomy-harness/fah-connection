#!/usr/bin/env python3
"""Нормализация событий и идемпотентный append в JSONL event-store."""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

# Поля, из которых выводится канонический id события без id/run_id.
_IDENTITY_FIELDS = ("type", "title", "detail", "url", "source")
# Секреты в свободном тексте: значения известных секретов и типовые паттерны.
_SECRET_QUERY = re.compile(
    r"(?i)([?&](?:api_?key|token|access_token|secret|password|key)=)[^&#\s]+"
)
_BEARER = re.compile(r"(?i)\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}")

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STORE_PATH = ROOT / "data" / "events.jsonl"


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


def _required_text(payload: Mapping[str, Any], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError(f"{field} must be a non-empty string")
    return value.strip()


def _optional_text(payload: Mapping[str, Any], field: str, default: str = "") -> str:
    value = payload.get(field, default)
    if value is None:
        value = ""
    if not isinstance(value, str):
        raise EventValidationError(f"{field} must be a string")
    return value.strip()


def _optional_identifier(payload: Mapping[str, Any], field: str) -> str | None:
    value = payload.get(field)
    if value is None or value == "":
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise EventValidationError(f"{field} must be a string or integer")
    normalized = str(value).strip()
    if not normalized:
        return None
    return normalized


def redact_text(value: str, secret_values: Iterable[str] = ()) -> str:
    """Удалить известные значения секретов и типовые токены из текста."""
    text = str(value)
    for secret in sorted({str(item) for item in secret_values if str(item)}, key=len, reverse=True):
        text = text.replace(secret, "***")
    text = _SECRET_QUERY.sub(r"\1***", text)
    return _BEARER.sub(r"\1***", text)


def _redact(value: Any, secret_values: Iterable[str]) -> Any:
    if isinstance(value, str):
        return redact_text(value, secret_values)
    if isinstance(value, list):
        return [_redact(item, secret_values) for item in value]
    if isinstance(value, dict):
        return {str(key): _redact(item, secret_values) for key, item in value.items()}
    return value


def _event_id(event: Mapping[str, Any]) -> str:
    """Канонический id события (как в core event_store._event_id).

    run_id -> ``run:<run_id>:<type>``; иначе sha256 канонического JSON от
    type/title/detail/url/source (received_at не входит) для дедупа повторов.
    """

    run_id = str(event.get("run_id") or "").strip()
    if run_id:
        return f"run:{run_id}:{event.get('type', '')}"
    canonical = json.dumps(
        {key: event.get(key) for key in _IDENTITY_FIELDS},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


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
    event: dict[str, Any] = {
        "type": _required_text(payload, "type"),
        "title": _required_text(payload, "title"),
        "detail": _optional_text(payload, "detail"),
        "url": _optional_text(payload, "url"),
        "received_at": received_at
        or datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "source": _optional_text(payload, "source", source) or source,
    }
    for field in ("id", "run_id"):
        value = _optional_identifier(payload, field)
        if value is not None:
            event[field] = value
    # Секреты вычищаются до вывода id: в store/export не остаётся их значений.
    event = _redact(event, secret_values)
    # Если продюсер не прислал идентификатор, выводим канонический id сами:
    # повтор того же события (без id/run_id) дедуплицируется в store.
    event["id"] = str(event.get("id") or _event_id(event))
    return event


def event_identity(event: Mapping[str, Any]) -> tuple[str, str] | None:
    """Канонический event id: id, либо run_id (совместимость со старым store)."""

    if event.get("id") not in (None, ""):
        return ("id", str(event["id"]))
    if event.get("run_id") not in (None, ""):
        return ("run_id", str(event["run_id"]))
    return None


def _parse_lines(lines: list[str], path: Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for line_number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as exc:
            raise EventStoreError(f"invalid JSONL at line {line_number} in {path}") from exc
        if not isinstance(event, dict):
            raise EventStoreError(f"event at line {line_number} in {path} is not an object")
        events.append(event)
    return events


class EventStore:
    """JSONL-хранилище с lock на время проверки id и append."""

    def __init__(self, path: str | os.PathLike[str] | None = None) -> None:
        self.path = Path(path) if path is not None else default_store_path()

    def read_events(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        with self.path.open("r", encoding="utf-8") as handle:
            return _parse_lines(handle.readlines(), self.path)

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
        identity = event_identity(event)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a+", encoding="utf-8") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            handle.seek(0)
            events = _parse_lines(handle.readlines(), self.path)
            if identity is not None:
                for existing in events:
                    if event_identity(existing) == identity:
                        return AppendResult(existing, False)
            handle.seek(0, os.SEEK_END)
            handle.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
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
