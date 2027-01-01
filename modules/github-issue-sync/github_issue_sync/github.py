#!/usr/bin/env python3
"""Минимальный GitHub REST-клиент модуля: инъектируемый транспорт и retry.

Транспорт по умолчанию — ``urllib.request.urlopen``; unit-тесты подменяют его
фейком и в сеть не ходят. Наружу отдаются только статус и короткая причина:
тело ответа, URL с query и заголовки (там токен) никогда не логируются.
"""
from __future__ import annotations

import http.client
import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

API = "https://api.github.com"
API_VERSION = "2022-11-28"
USER_AGENT = "fah-connection-github-issue-sync/1"
REQUEST_TIMEOUT = 5.0
MAX_ATTEMPTS = 2
RETRY_BACKOFF_SECONDS = 0.5
MAX_RETRY_AFTER_SECONDS = 10
PER_PAGE = 100
MAX_PAGES = 100
# Потолок тела ответа GitHub API: без него вредоносный/сбойный сервер
# заставляет держать в памяти гигабайты.
MAX_RESPONSE_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True)
class Response:
    """Ответ транспорта: статус, сырое тело, заголовки."""

    status: int
    body: bytes = b""
    headers: Mapping[str, str] = field(default_factory=dict)


class ApiError(RuntimeError):
    """Ошибка GitHub API: статус и причина без тела ответа и заголовков."""

    def __init__(self, status: int | None, reason: str) -> None:
        self.status = status
        self.reason = reason
        message = f"HTTP {status}: {reason}" if status is not None else reason
        super().__init__(message)


Transport = Callable[[str, str, Mapping[str, str], bytes | None], Response]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Redirect не преследуется: Authorization: Bearer не уедет на чужой хост."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        return None


def default_transport(
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    *,
    timeout: float = REQUEST_TIMEOUT,
) -> Response:
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    opener = urllib.request.build_opener(_NoRedirect)
    try:
        with opener.open(request, timeout=timeout) as response:
            status = int(response.status)
            payload = response.read(MAX_RESPONSE_BYTES + 1)
            if len(payload) > MAX_RESPONSE_BYTES:
                raise ApiError(status, "response body too large")
            return Response(status, payload, dict(response.headers))
    except urllib.error.HTTPError as exc:
        try:
            payload = exc.read(MAX_RESPONSE_BYTES)
        except (OSError, http.client.HTTPException):
            # Обрыв тела ошибки (IncompleteRead/BadStatusLine) - не повод
            # выходить сырым исключением: тело ошибки не нужно, статус есть.
            payload = b""
        finally:
            exc.close()
        return Response(int(exc.code), payload, dict(exc.headers or {}))


def _retry_after(headers: Mapping[str, str], default: float | None = None) -> float | None:
    """Retry-After из заголовков: целые секунды, 0..MAX, иначе default."""
    value = headers.get("Retry-After") or headers.get("retry-after")
    if value is None:
        return default
    try:
        seconds = int(str(value).strip())
    except (TypeError, ValueError):
        return default
    return float(max(0, min(seconds, MAX_RETRY_AFTER_SECONDS)))


def request(
    method: str,
    url: str,
    *,
    headers: Mapping[str, str],
    body: bytes | None = None,
    transport: Transport | None = None,
    sleep: Callable[[float], None] = time.sleep,
    attempts: int = MAX_ATTEMPTS,
    retry: bool = True,
) -> Any:
    """HTTP-запрос с retry на 429/403 (secondary rate limit)/5xx/сеть; JSON или ApiError.

    ``retry=False`` для неидемпотентных вызовов (POST): слепой повтор после
    сетевой ошибки/5xx мог бы применить запрос дважды. Такие вызовы делают
    ровно одну попытку, решение о повторе принимает вызывающий код после
    проверки фактического состояния (см. ``create_issue``).
    """
    send = transport or default_transport
    attempts = max(1, attempts)
    last_status: int | None = None
    for attempt in range(1, attempts + 1):
        try:
            response = send(method, url, headers, body)
        except (OSError, ValueError, http.client.HTTPException) as exc:
            # URLError/timeout/connection errors (OSError), invalid URL
            # (ValueError) и битый HTTP-ответ http.client (BadStatusLine/
            # IncompleteRead/InvalidURL/LineTooLong - HTTPException, не OSError):
            # текст исключения может содержать URL с токеном, поэтому наружу
            # только класс.
            last_status = None
            if retry and attempt < attempts:
                sleep(RETRY_BACKOFF_SECONDS * attempt)
                continue
            raise ApiError(None, f"network error ({exc.__class__.__name__})") from None
        status = int(response.status)
        if 200 <= status < 300:
            if not response.body:
                return None
            try:
                return json.loads(response.body.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, RecursionError):
                # JSONDecodeError - подкласс ValueError; int > 4300 цифр
                # (ValueError) и глубокая вложенность (RecursionError) из
                # json.loads тоже отказ, а не traceback.
                raise ApiError(status, "malformed response body") from None
        last_status = status
        if status == 429 and retry and attempt < attempts:
            wait = _retry_after(response.headers, RETRY_BACKOFF_SECONDS)
            sleep(RETRY_BACKOFF_SECONDS if wait is None else wait)
            continue
        if status == 403 and retry and attempt < attempts:
            # Secondary rate limit: GitHub отвечает 403 с Retry-After.
            # Без заголовка 403 считается терминальным (права/доступ).
            wait = _retry_after(response.headers)
            if wait is not None:
                sleep(wait)
                continue
        if 500 <= status < 600 and retry and attempt < attempts:
            sleep(RETRY_BACKOFF_SECONDS * attempt)
            continue
        raise ApiError(status, "API error")
    raise ApiError(last_status, "API error")


def auth_headers(token: str, *, write: bool = False) -> dict[str, str]:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": API_VERSION,
        "User-Agent": USER_AGENT,
    }
    if write:
        headers["Content-Type"] = "application/json"
    return headers


def issues_url(repo: str, suffix: str = "") -> str:
    return f"{API}/repos/{repo}/issues{suffix}"


def list_issues(
    repo: str,
    token: str,
    *,
    transport: Transport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """GET issues (state=all) по 100 на страницу, пока страница не пустая/неполная.

    Защитный предел ``MAX_PAGES``: если и после него страницы полные, обход
    прерывается явной ошибкой (не тихим обрывом), чтобы сломанный сервер,
    вечно отдающий по 100, не зациклил цикл.
    """
    items: list[dict[str, Any]] = []
    for page in range(1, MAX_PAGES + 1):
        url = f"{issues_url(repo)}?state=all&per_page={PER_PAGE}&page={page}"
        payload = request(
            "GET", url, headers=auth_headers(token), transport=transport, sleep=sleep
        )
        if not isinstance(payload, list):
            raise ApiError(None, "malformed issues list")
        items.extend(item for item in payload if isinstance(item, dict))
        if len(payload) < PER_PAGE:
            return items
    raise ApiError(
        None,
        f"issues pagination exceeded MAX_PAGES={MAX_PAGES} "
        f"(~{MAX_PAGES * PER_PAGE} issues)",
    )


def find_issue(items: list[dict[str, Any]], marker: str) -> tuple[int, str] | None:
    """Первое issue с маркером в теле: (number, body).

    GitHub отдаёт в /issues и pull request'ы (у них есть поле ``pull_request``):
    маркер в теле PR (например, цитата тела issue) не делает PR нашим issue,
    иначе sync обновлял бы PR вместо создания/обновления issue.
    """
    for item in items:
        if item.get("pull_request") is not None:
            continue
        number = item.get("number")
        body = item.get("body")
        if (
            isinstance(number, int)
            and not isinstance(number, bool)
            and isinstance(body, str)
            and marker in body
        ):
            return number, body
    return None


def _issue_payload(method: str, url: str, token: str, payload: dict[str, Any],
                   transport: Transport | None, sleep: Callable[[float], None],
                   *, retry: bool = True) -> dict[str, Any]:
    result = request(
        method,
        url,
        headers=auth_headers(token, write=True),
        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        transport=transport,
        sleep=sleep,
        retry=retry,
    )
    if not isinstance(result, dict):
        raise ApiError(None, "malformed issue response")
    return result


def _maybe_not_applied(error: ApiError) -> bool:
    """True для сбоя, после которого POST мог не примениться: сеть или 5xx.

    401/403/404/429 и прочие 4xx GitHub отдаёт до создания issue, повторный
    поиск для них не нужен.
    """
    return error.status is None or 500 <= int(error.status) < 600


def create_issue(
    repo: str,
    token: str,
    title: str,
    body: str,
    *,
    marker: str | None = None,
    transport: Transport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """POST issue без слепого retry; после сбоя - поиск по маркеру (GET).

    POST не идемпотентен: если issue уже создан, а ответ потерян, повтор дал бы
    дубликат с тем же маркером. Поэтому POST делается ровно один раз; при
    сетевой ошибке/5xx и известном маркере выполняется GET-поиск: нашли - его
    и возвращаем (``recovered: True``), не нашли - fail-closed с исходной
    ошибкой (следующая доставка события начнёт с GET-дедупа).
    """
    try:
        return _issue_payload(
            "POST",
            issues_url(repo),
            token,
            {"title": title, "body": body},
            transport,
            sleep,
            retry=False,
        )
    except ApiError as exc:
        if marker is None or not _maybe_not_applied(exc):
            raise
        try:
            items = list_issues(
                repo, token, transport=transport, sleep=sleep
            )
        except ApiError:
            raise exc from None
        found = find_issue(items, marker)
        if found is None:
            raise exc from None
        number, old_body = found
        return {"number": number, "body": old_body, "recovered": True}


def update_issue(
    repo: str,
    token: str,
    number: int,
    body: str,
    *,
    transport: Transport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    return _issue_payload(
        "PATCH",
        issues_url(repo, f"/{int(number)}"),
        token,
        {"body": body},
        transport,
        sleep,
    )
