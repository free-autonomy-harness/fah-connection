#!/usr/bin/env python3
"""Telegram-коннектор FAH (P4.2): доставка события в чат.

Вход — JSON события (тип, title, detail, url). Отправка через Bot API
`sendMessage`; токен и chat id — только из env (secrets репо). Fail-soft:
сетевые ошибки/429 — retry с backoff, в лог пишется причина БЕЗ токена;
недоступность Telegram не роняет цикл харнеса (exit 0 с пометкой skipped).
"""
from __future__ import annotations

import http.client
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

# Workflow запускает этот файл как script, поэтому корень репозитория добавляем явно.
ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fah_connection.bus import EventBus  # noqa: E402
from fah_connection.event_store import EventStoreError, EventValidationError  # noqa: E402
from fah_connection.stdio import read_event_stdin  # noqa: E402

API = "https://api.telegram.org"
TIMEOUT = 15
MAX_TEXT_LENGTH = 3900
# Тело ответа Telegram (JSON) маленькое; без лимита чужой/сбойный endpoint
# заставляет держать в памяти гигабайты.
MAX_RESPONSE_BYTES = 64 * 1024


def send_message(
    token: str,
    chat_id: str,
    text: str,
    *,
    timeout: int = TIMEOUT,
    parse_mode: str | None = None,
) -> dict:
    payload = {
        "chat_id": chat_id,
        "text": text[:MAX_TEXT_LENGTH],
        "disable_web_page_preview": True,
    }
    if parse_mode is not None:
        payload["parse_mode"] = parse_mode
    req = urllib.request.Request(
        f"{API}/bot{token}/sendMessage",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(MAX_RESPONSE_BYTES + 1)
        if len(raw) > MAX_RESPONSE_BYTES:
            raise ValueError("Telegram response body too large")
        return json.loads(raw)


def _retry_after(body: object, default: int = 2) -> int:
    """retry_after из ответа Telegram: целое, не отрицательное, не более 30."""

    value = default
    if isinstance(body, dict):
        parameters = body.get("parameters")
        if isinstance(parameters, dict):
            try:
                value = int(parameters.get("retry_after", default))
            except (TypeError, ValueError):
                value = default
    return max(0, min(value, 30))


def _accepted(body: object) -> bool:
    """Telegram отвечает HTTP 200 и с {"ok": false}: успех только ok is True."""

    return isinstance(body, dict) and body.get("ok") is True


def send_with_retry(
    token: str,
    chat_id: str,
    text: str,
    *,
    attempts: int = 3,
    parse_mode: str | None = None,
) -> bool:
    """Отправка с retry (429/сеть). Возвращает True только при ok is True."""
    for attempt in range(1, attempts + 1):
        try:
            body = send_message(token, chat_id, text, parse_mode=parse_mode)
        except urllib.error.HTTPError as exc:
            try:
                code = exc.code
                if code == 429 and attempt < attempts:
                    try:
                        # Канон send_message ниже: читается MAX+1, oversized-тело
                        # отклоняется fail-closed (default retry_after, парсинга
                        # нет) -- без +1 oversized-ответ читался ровно лимитом.
                        raw = exc.read(MAX_RESPONSE_BYTES + 1)
                        if len(raw) > MAX_RESPONSE_BYTES:
                            error_body = {}
                        else:
                            error_body = json.loads(raw.decode("utf-8", "replace"))
                    except (OSError, http.client.HTTPException, ValueError, RecursionError):
                        error_body = {}
                    time.sleep(_retry_after(error_body))
                    continue
                if 500 <= code < 600 and attempt < attempts:
                    time.sleep(2 * attempt)
                    continue
                print(f"[telegram] HTTP {code} — skip", file=sys.stderr)
                return False
            finally:
                exc.close()
        except (OSError, http.client.HTTPException):
            # URLError, timeout and connection errors (OSError) and malformed
            # HTTP responses (http.client.HTTPException: BadStatusLine,
            # IncompleteRead). Do not log the exception: it can contain the
            # credential-bearing URL.
            if attempt < attempts:
                time.sleep(2 * attempt)
                continue
            print("[telegram] network error — skip", file=sys.stderr)
            return False
        except (ValueError, RecursionError):
            # HTTP 200 с невалидным/слишком глубоким JSON: тело ответа не логируем.
            print("[telegram] malformed API response — skip", file=sys.stderr)
            return False
        if _accepted(body):
            return True
        error_code = body.get("error_code") if isinstance(body, dict) else None
        if error_code == 429 and attempt < attempts:
            time.sleep(_retry_after(body))
            continue
        # Тело ответа не логируем: Telegram может вернуть эхо запроса.
        print(
            f"[telegram] API error {error_code if error_code is not None else 'unknown'} — skip",
            file=sys.stderr,
        )
        return False
    return False


def format_event(event: dict) -> str:
    """Короткая человеческая строка события (не JSON)."""
    kind = str(event.get("type") or "event")
    title = str(event.get("title") or "").strip()
    detail = str(event.get("detail") or "").strip()
    url = str(event.get("url") or "").strip()
    parts = [f"[{kind}] {title}".strip()]
    if detail:
        parts.append(detail)
    if url:
        parts.append(url)
    return "\n".join(parts)[:MAX_TEXT_LENGTH]


def healthcheck() -> bool:
    """Локальный health-check без сети: секреты и Telegram не требуются."""

    return callable(send_message) and MAX_TEXT_LENGTH > 0


EXIT_SKIPPED = 3


def read_stdin_event() -> dict | None:
    """Событие от шины (JSON в stdin); в терминале/пустом stdin — None.

    Размер stdin ограничен (fail-closed): превышение -> StdinEventTooLarge
    (подкласс ValueError), существующие обработчики ловят его как есть.
    """

    stream = sys.stdin
    raw = read_event_stdin(stream)
    if not raw:
        return None
    try:
        event = json.loads(raw)
    except RecursionError as exc:
        raise ValueError("event JSON is nested too deeply") from exc
    if not isinstance(event, dict):
        raise ValueError("event must be a JSON object")
    return event


def deliver_event(event: dict) -> bool:
    """Consumer сохранённого события; отсутствие секретов и сбой API fail-soft."""

    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("[telegram] TELEGRAM_BOT_TOKEN/CHAT_ID не заданы — skip", file=sys.stderr)
        return False
    ok = send_with_retry(token, chat_id, format_event(event))
    print(f"[telegram] {'delivered' if ok else 'skipped'}", file=sys.stderr)
    return ok


def main(argv: list[str] | None = None) -> int:
    """Две роли: top-level repository_dispatch и модуль-подписчик шины."""

    args = sys.argv[1:] if argv is None else argv
    if "--healthcheck" in args:
        return 0 if healthcheck() else 1
    raw = os.environ.get("EVENT_JSON", "").strip()
    if raw:
        # Существующая точка repository_dispatch: append до любых consumers.
        try:
            result = EventBus().publish_json(raw)
        except EventValidationError as exc:
            print(f"[event-store] {exc} — skip", file=sys.stderr)
            return 0
        except (EventStoreError, OSError):
            print("[event-store] unavailable — skip", file=sys.stderr)
            return 0
        print(
            f"[event-store] {'appended' if result.append.appended else 'duplicate'}",
            file=sys.stderr,
        )
        for module in result.modules:
            print(f"[{module.module}] {module.status}", file=sys.stderr)
        return 0
    try:
        event = read_stdin_event()
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"[telegram] invalid event: {exc} — skip", file=sys.stderr)
        return 2
    if event is None:
        print("[telegram] EVENT_JSON/stdin пуст — skip", file=sys.stderr)
        return 0
    return 0 if deliver_event(event) else EXIT_SKIPPED


if __name__ == "__main__":
    raise SystemExit(main())
