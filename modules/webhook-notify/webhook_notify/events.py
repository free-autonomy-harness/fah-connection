#!/usr/bin/env python3
"""webhook-notify: POST события шины FAH на URL получателя с HMAC-SHA256.

Контракт исполнения шины (``fah_connection.executor``): модуль запускается
отдельным subprocess-ом, ``cwd`` - каталог ``module.yml``, сохранённое событие
приходит JSON-объектом в stdin, а в env передаются только базовые переменные и
значения объявленных ``required_secrets``.

Коды выхода entrypoint:
- ``0`` - доставлено (2xx);
- ``3`` - пропущено: 4xx без retry, исчерпаны retryable-попытки, сеть/таймаут,
  битый HTTP-ответ (``http.client.HTTPException``), невалидный URL или
  отсутствующие переменные (шина до-доставит при повторе);
- ``2`` - невалидный stdin JSON (постоянная ошибка входа).

Redaction: URL - capability URL, то есть секрет; ни URL, ни его path/query, ни
``FAH_WEBHOOK_SECRET``, ни заголовки, ни тела запроса/ответа не печатаются.
В stderr только номер попытки, HTTP-статус и класс ошибки.
"""
from __future__ import annotations

import http.client
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping
from urllib.parse import urlsplit

# При direct-запуске скриптом (не через шину) пакета нет в sys.path.
MODULE_ROOT = Path(__file__).resolve().parents[1]
if str(MODULE_ROOT) not in sys.path:
    sys.path.insert(0, str(MODULE_ROOT))

# Ограниченное чтение stdin живёт в ядре шины (корень репозитория).
BUS_ROOT = MODULE_ROOT.parents[1]
if BUS_ROOT.is_dir() and str(BUS_ROOT) not in sys.path:
    sys.path.insert(0, str(BUS_ROOT))

from fah_connection.stdio import read_event_stdin  # noqa: E402
from webhook_notify import signing  # noqa: E402

URL_ENV = "FAH_WEBHOOK_URL"
SECRET_ENV = "FAH_WEBHOOK_SECRET"

EXIT_DELIVERED = 0
EXIT_ERROR = 2
EXIT_SKIPPED = 3

# Бюджет доставки: 3 попытки x 5 с + backoff 0.5/1.0 = 16.5 с < 30 с таймаута шины.
MAX_ATTEMPTS = 3
TIMEOUT_SECONDS = 5.0
BACKOFF_SECONDS: tuple[float, ...] = (0.5, 1.0)
MAX_RETRY_AFTER_SECONDS = 10
DELIVERY_BUDGET_SECONDS = 16.5

RETRYABLE_STATUS = frozenset({408, 429})

_ERROR_CLASS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


class TransportError(RuntimeError):
    """Сеть/таймаут: retryable. Текст исходного исключения не сохраняется."""

    def __init__(self, reason: str = "network") -> None:
        safe = _safe_class(reason)
        super().__init__(safe)
        self.reason = safe


@dataclass(frozen=True)
class Response:
    """Ответ транспорта: только статус и заголовки, тело не нужно и не хранится."""

    status: int
    headers: Mapping[str, str] = field(default_factory=dict)


def _safe_class(name: object) -> str:
    """Имя класса ошибки для лога: только безопасный идентификатор."""

    text = str(name)
    return text if _ERROR_CLASS_RE.fullmatch(text) else "error"


def _log(message: str) -> None:
    print(f"[webhook-notify] {message}", file=sys.stderr)


# --- транспорт --------------------------------------------------------------


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Redirect не преследуется: тело и подпись не уедут на чужой хост."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        return None


def post(
    url: str,
    body: bytes,
    headers: Mapping[str, str],
    timeout: float,
) -> Response:
    """Один POST без redirect-ов. Ошибка сети -> TransportError без URL."""

    request = urllib.request.Request(
        url, data=body, headers=dict(headers), method="POST"
    )
    opener = urllib.request.build_opener(_NoRedirect)
    try:
        with opener.open(request, timeout=timeout) as response:
            return Response(
                int(response.status),
                {str(key): str(value) for key, value in response.headers.items()},
            )
    except urllib.error.HTTPError as exc:
        # 3xx/4xx/5xx: нужны только код и заголовки (Retry-After); тело не читаем.
        try:
            status = int(exc.code)
            response_headers = {
                str(key): str(value) for key, value in (exc.headers or {}).items()
            }
        finally:
            exc.close()
        return Response(status, response_headers)
    except (OSError, ValueError, http.client.HTTPException) as exc:
        # URLError/timeout/reset - OSError; битый ответ/URL - HTTPException
        # (InvalidURL, BadStatusLine, IncompleteRead). Текст исключения может
        # содержать URL (capability-токен), поэтому наружу отдаётся только имя
        # класса.
        raise TransportError(exc.__class__.__name__) from None


# --- классификация и retry --------------------------------------------------


def _retryable(status: int) -> bool:
    return status in RETRYABLE_STATUS or 500 <= status < 600


def _retry_after(response: Response | None) -> float | None:
    """Retry-After: целое число секунд, 0..10; иначе None (используем backoff)."""

    if response is None:
        return None
    raw = None
    for key, value in response.headers.items():
        if str(key).lower() == "retry-after":
            raw = value
            break
    if raw is None:
        return None
    try:
        seconds = int(str(raw).strip())
    except (TypeError, ValueError):
        return None
    return float(max(0, min(seconds, MAX_RETRY_AFTER_SECONDS)))


def _delay_for(response: Response | None, attempt: int) -> float:
    if response is not None and response.status == 429:
        retry_after = _retry_after(response)
        if retry_after is not None:
            return retry_after
    return BACKOFF_SECONDS[min(attempt - 1, len(BACKOFF_SECONDS) - 1)]


def valid_url(url: str) -> bool:
    """http/https, есть host, нет userinfo; query допускается (но не логируется)."""

    try:
        parts = urlsplit(url)
        hostname = parts.hostname
    except ValueError:
        return False
    return (
        parts.scheme in ("http", "https")
        and bool(hostname)
        and parts.username is None
        and parts.password is None
    )


def _utc_timestamp(moment: datetime) -> str:
    return str(int(moment.timestamp()))


def _sent_at(moment: datetime) -> str:
    moment = moment.astimezone(timezone.utc)
    return f"{moment.strftime('%Y-%m-%dT%H:%M:%S')}.{moment.microsecond // 1000:03d}Z"


def deliver(
    event: Mapping[str, Any],
    *,
    url: str,
    secret: str,
    transport: Callable[..., Response] = post,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    sent_at: str | None = None,
    now: datetime | None = None,
) -> bool:
    """Доставить событие: True только на 2xx; retry 408/429/5xx/сеть.

    Тело, timestamp и подпись фиксируются до retry-цикла: между попытками
    меняется только ``X-FAH-Delivery-Attempt``, поэтому получатель может
    дедуплицировать повторы по ``X-FAH-Event-Id``.
    """

    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    if sent_at is None:
        sent_at = _sent_at(moment)
    payload = signing.render_payload(event, sent_at=sent_at)
    body = signing.canonical_json(payload)
    timestamp = _utc_timestamp(moment)
    deadline = clock() + DELIVERY_BUDGET_SECONDS

    for attempt in range(1, MAX_ATTEMPTS + 1):
        response: Response | None = None
        error_class: str | None = None
        try:
            response = transport(
                url,
                body,
                signing.headers(event, secret, timestamp, body, attempt),
                TIMEOUT_SECONDS,
            )
        except TransportError as exc:
            error_class = exc.reason
        except (TimeoutError, OSError, http.client.HTTPException) as exc:
            # HTTPException - не OSError (битый ответ/URL от транспорта);
            # ловится здесь на случай нестандартного transport-а.
            error_class = _safe_class(exc.__class__.__name__)

        if response is not None and 200 <= response.status < 300:
            _log(f"attempt={attempt} status={response.status} result=delivered")
            return True

        retryable = response is None or _retryable(response.status)
        if response is not None:
            _log(
                f"attempt={attempt} status={response.status} "
                f"result={'retry' if retryable else 'failed'}"
            )
        else:
            _log(f"attempt={attempt} error={error_class or 'error'} result=retry")

        if not retryable or attempt >= MAX_ATTEMPTS:
            return False

        remaining = deadline - clock()
        if remaining <= 0:
            _log(f"attempt={attempt} result=budget-exhausted")
            return False
        sleep(min(_delay_for(response, attempt), remaining))
    return False


def consume(
    event: Mapping[str, Any],
    *,
    transport: Callable[..., Response] = post,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    now: datetime | None = None,
) -> bool:
    """Обработать событие шины; False = skip (exit 3), без исключений наружу."""

    url = os.environ.get(URL_ENV, "").strip()
    secret = os.environ.get(SECRET_ENV, "").strip()
    if not url or not secret:
        _log(f"missing {URL_ENV}/{SECRET_ENV} - skip")
        return False
    if not valid_url(url):
        _log(f"invalid {URL_ENV} - skip")
        return False
    delivered = deliver(
        event,
        url=url,
        secret=secret,
        transport=transport,
        sleep=sleep,
        clock=clock,
        now=now,
    )
    _log("delivered" if delivered else "skipped")
    return delivered


# --- entrypoint -------------------------------------------------------------


def healthcheck() -> bool:
    """Локальная проверка кода и констант: без env, без сети, без секретов."""

    if not callable(post) or not callable(signing.sign):
        return False
    if not 0 < TIMEOUT_SECONDS < 30 or MAX_ATTEMPTS < 1:
        return False
    payload = signing.render_payload(
        {"id": "healthcheck", "type": "daily_digest"},
        sent_at="1970-01-01T00:00:00.000Z",
    )
    event = payload.get("event")
    return isinstance(event, dict) and event.get("id") == "healthcheck"


def read_event(stream: Any) -> dict[str, Any] | None:
    # Размер stdin ограничен (fail-closed): превышение -> StdinEventTooLarge,
    # поймается ниже как ValueError без эха содержимого.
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


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--healthcheck" in args:
        return EXIT_DELIVERED if healthcheck() else 1
    try:
        event = read_event(sys.stdin)
    except (json.JSONDecodeError, ValueError):
        # Текст исключения может содержать фрагмент события - не печатаем его.
        _log("invalid event JSON - error")
        return EXIT_ERROR
    if event is None:
        _log("no event on stdin - skip")
        return EXIT_SKIPPED
    try:
        delivered = consume(event)
    except Exception as exc:  # noqa: BLE001 - последний барьер: fail-soft exit 3
        # Текст исключения может содержать URL (capability-токен) - только класс.
        _log(f"unexpected {_safe_class(exc.__class__.__name__)} - skip")
        return EXIT_SKIPPED
    return EXIT_DELIVERED if delivered else EXIT_SKIPPED


if __name__ == "__main__":
    raise SystemExit(main())
