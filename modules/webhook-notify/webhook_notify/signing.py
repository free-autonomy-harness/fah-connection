"""Payload, HMAC-подпись и заголовки webhook-notify.

Чистые функции без сети и без чтения env: их используют entrypoint,
healthcheck и unit-тесты. Секреты сюда не логируются - модуль вообще ничего
не печатает из этого файла; тексты для stderr формирует ``events.py``.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import re
from typing import Any, Iterable, Mapping

MODULE_NAME = "webhook-notify"
PAYLOAD_SCHEMA = "fah-event/v1"
USER_AGENT = "fah-connection-webhook/1"

# Whitelist полей события: payload собирается из них, а не копирует вход.
EVENT_FIELDS = (
    "id",
    "run_id",
    "type",
    "title",
    "detail",
    "url",
    "source",
    "received_at",
)
OPTIONAL_EVENT_FIELDS = frozenset({"run_id"})

_HEADER_UNSAFE = re.compile(r"[^\x20-\x7e]")
_MAX_HEADER_VALUE = 200
_SECRET_QUERY = re.compile(
    r"(?i)([?&](?:token|api[_-]?key|apikey|secret|password|access[_-]?token)=)[^&\s]+"
)

try:  # Под шиной корень репозитория в PYTHONPATH; standalone-запуск - fallback.
    from fah_connection.event_store import redact_text as _bus_redact_text
except ImportError:  # pragma: no cover - зависит от способа запуска
    _bus_redact_text = None


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def header_value(value: Any) -> str:
    """Значение HTTP-заголовка: printable ASCII без CR/LF и с лимитом длины."""
    return _HEADER_UNSAFE.sub("?", _text(value))[:_MAX_HEADER_VALUE]


def event_id_header(value: Any) -> str:
    """X-FAH-Event-Id: printable ASCII, ≤200 символов, без коллизий длинных id.

    Простое обрезание до 200 теряет различие двух длинных id и ломает dedup
    получателя. Если санитизированный id длиннее 200, оставляем префикс и
    добавляем стабильный sha256-суффикс: один id на всех retry даёт один и
    тот же заголовок, разные id различаются.
    """
    sanitized = _HEADER_UNSAFE.sub("?", _text(value))
    if len(sanitized) <= _MAX_HEADER_VALUE:
        return sanitized
    digest = hashlib.sha256(sanitized.encode("utf-8")).hexdigest()[:16]
    suffix = f"~{digest}"
    return sanitized[: _MAX_HEADER_VALUE - len(suffix)] + suffix


def event_payload(event: Mapping[str, Any]) -> dict[str, str]:
    """Whitelist полей события; ``run_id`` добавляется только когда он есть."""
    result: dict[str, str] = {}
    for field in EVENT_FIELDS:
        if field in OPTIONAL_EVENT_FIELDS and event.get(field) is None:
            continue
        result[field] = _text(event.get(field))
    return result


def render_payload(event: Mapping[str, Any], *, sent_at: str) -> dict[str, Any]:
    """Фиксированный конверт: schema/module/sent_at/event (шаблон в коде)."""
    return {
        "schema": PAYLOAD_SCHEMA,
        "module": MODULE_NAME,
        "sent_at": sent_at,
        "event": event_payload(event),
    }


def canonical_json(payload: Mapping[str, Any]) -> bytes:
    """Канонический JSON: одни и те же байты на всех retry-попытках."""
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def sign(secret: str, timestamp: str | int, body: bytes) -> str:
    """``sha256=<hex>`` от HMAC-SHA256(secret, ``"<timestamp>." + body``)."""
    message = f"{timestamp}.".encode("utf-8") + bytes(body)
    digest = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def headers(
    event: Mapping[str, Any],
    secret: str,
    timestamp: str | int,
    body: bytes,
    attempt: int,
) -> dict[str, str]:
    """Заголовки доставки: attempt меняется, body/timestamp/подпись - нет."""
    return {
        "Content-Type": "application/json; charset=utf-8",
        "User-Agent": USER_AGENT,
        "X-FAH-Event-Id": event_id_header(event.get("id")),
        "X-FAH-Event-Type": header_value(event.get("type")),
        "X-FAH-Timestamp": str(timestamp),
        "X-FAH-Delivery-Attempt": str(attempt),
        "X-FAH-Signature": sign(secret, timestamp, body),
    }


def redact_for_log(value: str, secret_values: Iterable[str] = ()) -> str:
    """Текст для лога: значения секретов и типовые query-токены вычищаются."""
    text = str(value)
    if _bus_redact_text is not None:
        return _bus_redact_text(text, secret_values)
    for secret in sorted(
        {str(item) for item in secret_values if str(item)}, key=len, reverse=True
    ):
        text = text.replace(secret, "***")
    return _SECRET_QUERY.sub(r"\1***", text)
