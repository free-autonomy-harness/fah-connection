#!/usr/bin/env python3
"""telegram-digest: фильтр типов, окно и MarkdownV2-дайджест в Telegram.

Шина запускает этот файл изолированным subprocess-ом: cwd - каталог модуля,
событие - JSON-объект в stdin, в env только ``TELEGRAM_BOT_TOKEN`` и
``TELEGRAM_CHAT_ID`` (required_secrets). Транспорт не дублируется:
отправка и разбор stdin - из ``connectors.telegram.send``. Состояние окна и
дедупа - ``state.py`` (файл под flock в ``$TMPDIR``).

Коды выхода: 0 - событие принято (в т.ч. поставлено в окно), 3 - skipped
(тип не наш/дубль/сбой отправки: событие может быть доставлено повторно),
2 - невалидный stdin.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

# Прямой запуск файлом (без PYTHONPATH шины): каталог модуля и корень шины -
# в sys.path. В шине оба уже приходят через PYTHONPATH от executor.
MODULE_DIR = Path(__file__).resolve().parents[1]
ROOT_DIR = MODULE_DIR.parents[1]
for _entry in (MODULE_DIR, ROOT_DIR):
    if str(_entry) not in sys.path:
        sys.path.insert(0, str(_entry))

from connectors.telegram import send  # noqa: E402
from fah_connection.event_store import redact_text  # noqa: E402
from telegram_digest import render, state  # noqa: E402

# Фильтр по типам: module.yml подписан шире, чтобы отбрасывать осознанно.
INCLUDE_TYPES = ("agent_failed", "daily_digest")
FLUSH_EVENTS = 20
WINDOW_SECONDS = 3600
MAX_ATTEMPTS = 2
EXIT_ERROR = 2
EXIT_SKIPPED = 3

Sender = Callable[..., bool]


def _credentials() -> tuple[str, str]:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    return token, chat_id


def event_key(event: Mapping[str, Any]) -> str:
    """Ключ дедупа: нормализованный id шины или стабильный хэш содержимого."""
    value = str(event.get("id") or "").strip()
    if value:
        return value
    canonical = json.dumps(
        {
            field: str(event.get(field) or "")
            for field in ("type", "title", "detail", "url", "source", "received_at")
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _log(message: str, token: str, chat_id: str) -> None:
    # Свободный текст события и сообщение проходят redaction известных секретов.
    print(redact_text(f"[telegram-digest] {message}", (token, chat_id)), file=sys.stderr)


def _finite_epoch(value: Any, fallback: float) -> float:
    """Конечный epoch из state; NaN/Infinity/огромные значения - fallback.

    Подсаженный state мог сохранить ``window_started`` как NaN/Infinity
    (``json.loads`` их принимает), а ``_parse`` в state.py ловит только
    TypeError/ValueError. ``datetime.fromtimestamp`` на таком значении падает
    ValueError/OverflowError вне StateError - ``consume`` давал traceback.
    Здесь значение нормализуется до рендера; сам рендер тоже проверяет.
    """
    try:
        number = float(value)
    except (TypeError, ValueError):
        return fallback
    if not math.isfinite(number):
        return fallback
    try:
        datetime.fromtimestamp(number, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return fallback
    return number


def should_flush(document: Mapping[str, Any], event_type: str, now: float) -> bool:
    """Ленивые триггеры: конец дня, 20 событий или часовое окно."""
    window_started = _finite_epoch(document.get("window_started", now), now)
    return (
        event_type == "daily_digest"
        or len(document.get("pending", [])) >= FLUSH_EVENTS
        or now - window_started >= WINDOW_SECONDS
    )


def consume(
    event: Mapping[str, Any],
    *,
    now: float | None = None,
    sender: Sender | None = None,
) -> bool:
    """Принять событие в окно и, если пора, отправить дайджест.

    True - событие обработано (в т.ч. отложено в окно), False - skip.
    ``now`` и ``sender`` инъектируются тестами; в проде - часы и
    ``send.send_with_retry``.
    """
    token, chat_id = _credentials()
    event_type = str(event.get("type") or "")
    if event_type not in INCLUDE_TYPES:
        _log(f"type {event_type!r} not included - skip", token, chat_id)
        return False
    if not token or not chat_id:
        _log("TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID are not set - skip", token, chat_id)
        return False
    try:
        # Lone-surrogate из JSON-escape не кодируется в UTF-8: иначе state._encode
        # падал сырым UnicodeEncodeError вместо skip.
        for field in state.SUMMARY_FIELDS:
            value = event.get(field)
            if value is not None:
                str(value).encode("utf-8")
        event_key(event)
    except (UnicodeEncodeError, ValueError):
        _log("invalid unicode in event - skip", token, chat_id)
        return False
    moment = time.time() if now is None else float(now)
    send_digest: Sender = sender or send.send_with_retry
    try:
        with state.locked(chat_id, now=moment) as document:
            raw_window = document.get("window_started")
            window_started = _finite_epoch(raw_window, moment)
            if raw_window != window_started:
                _log("invalid window_started in state - reset", token, chat_id)
            document["window_started"] = window_started
            # id шины не ограничен по длине: в state и дедуп он попадает только
            # в нормализованном виде (≤ MAX_FIELD_CHARS, длинные - sha256).
            key = state.short_id(event_key(event))
            if key in document["seen"]:
                _log("duplicate event - skip", token, chat_id)
                return False
            pending_ids = {str(item.get("id") or "") for item in document["pending"]}
            if key not in pending_ids:
                item = state.summary(event)
                item["id"] = key
                document["pending"].append(item)
            # Оптимистичная отметка: повтор события во время окна не задвоит его.
            document["seen"][key] = moment
            if not should_flush(document, event_type, moment):
                _log("queued", token, chat_id)
                return True
            try:
                text = render.render_digest(
                    document["pending"],
                    window_started=window_started,
                    now=moment,
                )
            except (ValueError, OverflowError, TypeError) as exc:
                # Fail-closed: невалидные данные рендера - skip без traceback,
                # pending сохраняется, дедуп-отметки снимаются как при сбое
                # отправки, чтобы повторная доставка повторила попытку.
                for item in document["pending"]:
                    document["seen"].pop(str(item.get("id") or ""), None)
                _log(f"digest render failed ({exc.__class__.__name__}) - skip",
                     token, chat_id)
                return False
            delivered = send_digest(
                token,
                chat_id,
                text,
                attempts=MAX_ATTEMPTS,
                parse_mode=render.PARSE_MODE,
            )
            if delivered:
                _log(f"digest delivered ({len(document['pending'])} events)", token, chat_id)
                document["pending"] = []
                document["window_started"] = moment
                return True
            # Недоставленный дайджест остаётся в pending, а его id снимаются с
            # seen: повторная доставка события должна повторить отправку.
            for item in document["pending"]:
                document["seen"].pop(str(item.get("id") or ""), None)
            _log("Telegram send failed - digest kept for retry", token, chat_id)
            return False
    except state.StateError as exc:
        _log(f"state unavailable ({exc}) - skip", token, chat_id)
        return False


def healthcheck() -> bool:
    """Локальная проверка без секретов и сети: state-путь, экранирование, транспорт."""
    try:
        path = state.state_path("healthcheck")
    except (OSError, ValueError):
        return False
    probe = path.parent
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    writable = probe.is_dir() and os.access(probe, os.W_OK)
    return (
        writable
        and render.md_escape("a.b_c") == "a\\.b\\_c"
        and callable(send.send_message)
        and 0 < FLUSH_EVENTS
        and WINDOW_SECONDS > 0
    )


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--healthcheck" in args:
        return 0 if healthcheck() else 1
    try:
        event = send.read_stdin_event()
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"[telegram-digest] invalid event: {exc} - skip", file=sys.stderr)
        return EXIT_ERROR
    if event is None:
        print("[telegram-digest] no event on stdin - skip", file=sys.stderr)
        return EXIT_SKIPPED
    return 0 if consume(event) else EXIT_SKIPPED


if __name__ == "__main__":
    raise SystemExit(main())
