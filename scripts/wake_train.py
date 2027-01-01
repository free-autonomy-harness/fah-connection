#!/usr/bin/env python3
"""fah-connection → manage / merge-train: явный wake через repository_dispatch.

Зачем: merge-train (manage-репо харнесса, роль ``manage`` в fah.config.yml)
слушает ``workflow_run completed`` только для workflow СВОЕГО репозитория
(``manage / manual-dev-merge``, ``ci``), плюс ``repository_dispatch
producer-complete`` и голодающий ``schedule`` (GitHub коалесцирует ``*/15``
до часов). Завершение ``ci`` в fah-connection до manage-репо не доходит,
поэтому PR ждёт часами следующего тика. Здесь workflow ci.yml в
fah-connection сам шлёт
``repository_dispatch producer-complete`` в manage-репо
(``POST /repos/{target}/dispatches``) — только сигнал «проснись»: решения
train принимает заново по API, payload исключительно advisory.

Контракт payload продублирован с ``merge_train.producer_complete_payload``:
  repository: ``owner/name`` (PR-репозиторий, здесь fah-connection)
  pr:         положительный int
  head_sha:   ровно 40 lowercase hex
  workflow:   необязательная непустая строка (имя workflow-источника, <=200)
  run_id:     необязательный положительный int (id прогона-источника)
Невалидные координаты → POST не отправляется (fail-closed по payload'у).

Fail-soft: ``main()`` всегда возвращает 0; ошибки сети/API/конфига только
логируются (redacted, значения секретов не печатаются). Пустой токен
(``WAKE_TOKEN``) → пропуск с одной строкой лога, без HTTP-вызова.

Target (manage-репо) не захардкожен: env-оверрайд ``HARNESS_MANAGE_REPO``
(полное ``owner/name`` или роль из ``fah.config.yml``) либо роль ``manage``
из ``fah.config.yml`` (stdlib-срез без PyYAML). Имя события — именованная
константа ``PRODUCER_COMPLETE_EVENT`` (+ env ``HARNESS_WAKE_EVENT_TYPE``),
лимиты/таймаут — именованные константы/env.

CLI: ``python3 scripts/wake_train.py`` — выполнить wake по env;
``python3 scripts/wake_train.py --print-target`` — вывести ``repo=`` и
``name=`` (для шага resolve, который скоупит App-токен на manage-репо).
Токен читается только из env-переменной ``WAKE_TOKEN``: в argv он не
принимается и в лог не печатается.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import stat
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "fah.config.yml"

# Роль manage-репо в fah.config.yml (repos.manage) — без литерала имени.
MANAGE_ROLE = "manage"
# env-оверрайд target'а (полное owner/name или роль из fah.config.yml).
ENV_MANAGE_REPO = "HARNESS_MANAGE_REPO"
# Входные env-и шага wake (значения передаются только через env, не в run).
ENV_TOKEN = "WAKE_TOKEN"
ENV_REPOSITORY = "WAKE_REPOSITORY"
ENV_PR = "WAKE_PR"
ENV_HEAD_SHA = "WAKE_HEAD_SHA"
ENV_WORKFLOW = "WAKE_WORKFLOW"
ENV_RUN_ID = "WAKE_RUN_ID"
ENV_EVENT_TYPE = "HARNESS_WAKE_EVENT_TYPE"
ENV_TIMEOUT = "HARNESS_WAKE_TIMEOUT"

# Документированный endpoint GitHub REST API (repository_dispatch).
API_BASE = "https://api.github.com"
DISPATCH_PATH = "/repos/{repo}/dispatches"
# Событие, которое слушает manage / merge-train
# (merge_train.py:PRODUCER_COMPLETE_ACTION). Именованная константа.
PRODUCER_COMPLETE_EVENT = "producer-complete"
# Имя workflow-источника по умолчанию (name в .github/workflows/ci.yml).
DEFAULT_WORKFLOW = "ci"
DEFAULT_TIMEOUT_SECONDS = 30.0
MAX_TIMEOUT_SECONDS = 120.0
# Лимит поля workflow — контракт merge_train.producer_complete_payload (<=200).
MAX_WORKFLOW_LEN = 200
# Предел цифр в числовых env-полях (защита int() от гигантских строк).
MAX_INT_DIGITS = 32
MAX_SAFE_INT = 2**53 - 1
# Потолок чтения fah.config.yml (единицы КБ; защита от огромного файла).
MAX_CONFIG_BYTES = 256 * 1024
# Границы чтения ответа/ошибки API (тело GitHub не читаем безлимитно).
MAX_RESPONSE_BYTES = 65_536
MAX_ERROR_BODY_CHARS = 300
MAX_ERROR_TEXT_CHARS = 500

REPO_RE = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*$"
)
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
EVENT_TYPE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
POSITIVE_INT_RE = re.compile(r"^[1-9][0-9]*$")
CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")

# Высокоуверенные формы секретов для redaction (без импортов из репо:
# скрипт самодостаточен и копируется в другие репозитории).
_SECRET_VALUE_RES: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}"),
    re.compile(r"\bnvapi-[A-Za-z0-9_-]{20,}"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{20,}"),
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"),
)


class WakeError(ValueError):
    """Ошибка конфигурации/координат wake (fail-closed: POST не шлётся)."""


class WakePayloadError(WakeError):
    """Невалидный payload для producer-complete."""


def _display(value: Any, limit: int = 80) -> str:
    """Безопасное короткое представление значения для лога ошибки."""
    text = repr(value)
    text = CONTROL_RE.sub("", text)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def redact(text: Any, *, extra_secrets: tuple[str, ...] = ()) -> str:
    """Скрыть известные секреты и токен-подобные формы в тексте ошибки."""
    if not text:
        return ""
    result = str(text)
    secrets = sorted(
        {s for s in extra_secrets if isinstance(s, str) and s},
        key=len,
        reverse=True,
    )
    for secret in secrets:
        result = result.replace(secret, "***")
    for rx in _SECRET_VALUE_RES:
        result = rx.sub("***", result)
    return result


def _safe_text(
    value: Any, *, token: str = "", limit: int = MAX_ERROR_TEXT_CHARS
) -> str:
    """Redaction-пайплайн для лога: паттерны, явный токен, control chars."""
    text = redact(value, extra_secrets=(token,) if token else ())
    text = CONTROL_RE.sub("", text)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _env_text(environ: Mapping[str, str], name: str) -> str:
    return str(environ.get(name) or "").strip()


def validate_repo(value: Any) -> str:
    """Строгая проверка ``owner/name`` без пробелов/newline/``..``."""
    if not isinstance(value, str):
        raise WakeError("repository: ожидается 'owner/name'")
    if not value or value != value.strip() or CONTROL_RE.search(value):
        raise WakeError("repository: ожидается 'owner/name' без пробелов")
    if not REPO_RE.fullmatch(value):
        raise WakeError("repository: ожидается 'owner/name'")
    owner, name = value.split("/", 1)
    if ".." in owner or ".." in name:
        raise WakeError("repository: ожидается 'owner/name'")
    return value


def _parse_positive_int(value: Any, field: str) -> int:
    """Принять int>0 или десятичную строку без знака/ведущих нулей."""
    if isinstance(value, bool) or value is None:
        raise WakePayloadError(f"{field}: ожидается целое > 0")
    if isinstance(value, int):
        number = value
    elif isinstance(value, str):
        text = value.strip()
        if (
            not text
            or len(text) > MAX_INT_DIGITS
            or not POSITIVE_INT_RE.fullmatch(text)
        ):
            raise WakePayloadError(f"{field}: ожидается целое > 0")
        number = int(text)
    else:
        raise WakePayloadError(f"{field}: ожидается целое > 0")
    if number <= 0 or number > MAX_SAFE_INT:
        raise WakePayloadError(f"{field}: вне диапазона 1..{MAX_SAFE_INT}")
    return number


def validate_head_sha(value: Any) -> str:
    """Exact 40 lowercase hex."""
    if not isinstance(value, str) or not SHA_RE.fullmatch(value):
        raise WakePayloadError("head_sha: ожидается 40 lowercase hex символов")
    return value


def _parse_workflow(value: Any) -> str | None:
    """Опциональный workflow: None опускается, иначе непустая строка <=200."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise WakePayloadError("workflow: ожидается строка")
    workflow = value.strip()
    if (
        not workflow
        or len(workflow) > MAX_WORKFLOW_LEN
        or CONTROL_RE.search(workflow)
    ):
        raise WakePayloadError(
            f"workflow: непустая строка <= {MAX_WORKFLOW_LEN} без control chars"
        )
    return workflow


def build_client_payload(
    *,
    repository: Any,
    pr: Any,
    head_sha: Any,
    workflow: Any = None,
    run_id: Any = None,
) -> dict[str, Any]:
    """Чистая валидация координат → ``client_payload`` producer-complete.

    Строгость зеркалит merge_train.producer_complete_payload: неверный тип
    или форма отклоняют весь payload (train не должен получить мусор).
    """
    repo = validate_repo(repository)
    pr_number = _parse_positive_int(pr, "pr")
    sha = validate_head_sha(head_sha)
    clean_workflow = _parse_workflow(workflow)
    client_payload: dict[str, Any] = {
        "repository": repo,
        "pr": pr_number,
        "head_sha": sha,
    }
    if clean_workflow is not None:
        client_payload["workflow"] = clean_workflow
    if run_id is not None:
        client_payload["run_id"] = _parse_positive_int(run_id, "run_id")
    return client_payload


def build_dispatch_payload(
    *,
    repository: Any,
    pr: Any,
    head_sha: Any,
    workflow: Any = DEFAULT_WORKFLOW,
    run_id: Any = None,
    event_type: Any = PRODUCER_COMPLETE_EVENT,
) -> dict[str, Any]:
    """Полное тело ``POST /repos/{target}/dispatches`` (чистая функция)."""
    if not isinstance(event_type, str) or not EVENT_TYPE_RE.fullmatch(event_type):
        raise WakePayloadError(f"event_type невалиден: {_display(event_type)}")
    return {
        "event_type": event_type,
        "client_payload": build_client_payload(
            repository=repository,
            pr=pr,
            head_sha=head_sha,
            workflow=workflow,
            run_id=run_id,
        ),
    }


# --- resolve target: env override → fah.config.yml (stdlib-срез) -----------
def _read_config_text(path: Path) -> str:
    flags = (
        os.O_RDONLY
        | getattr(os, "O_NONBLOCK", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise WakeError(
            f"fah.config.yml не читается: {type(exc).__name__}"
        ) from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise WakeError("fah.config.yml не является обычным файлом")
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            raw = handle.read(MAX_CONFIG_BYTES + 1)
    except OSError as exc:
        raise WakeError(
            f"fah.config.yml не читается: {type(exc).__name__}"
        ) from exc
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > MAX_CONFIG_BYTES:
        raise WakeError("fah.config.yml превышает лимит размера")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WakeError("fah.config.yml не является UTF-8") from exc


def _strip_yaml_scalar(value: str) -> str:
    text = value.split("#", 1)[0].strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        text = text[1:-1]
    return text


def _parse_identity(path: Path) -> dict[str, Any]:
    """Минимальный stdlib-срез ``owner`` + ``repos`` из fah.config.yml.

    Понимает ровно верхнеуровневый скаляр ``owner:`` и отображение
    ``repos:`` с дочерними строками ``роль: имя``; остальное игнорирует.
    Результат проходит ту же строгую проверку, что и остальные пути.
    """
    text = _read_config_text(path)
    owner = ""
    repos: dict[str, str] = {}
    in_repos = False
    repos_indent: int | None = None
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not line.startswith((" ", "\t")):
            in_repos = stripped == "repos:"
            repos_indent = None
            if stripped.startswith("owner:"):
                owner = _strip_yaml_scalar(stripped.split(":", 1)[1])
            continue
        if not in_repos:
            continue
        indent = len(line) - len(line.lstrip(" "))
        if indent == 0:
            continue
        if repos_indent is None:
            repos_indent = indent
        if indent != repos_indent:
            continue
        key, sep, value = stripped.partition(":")
        if not sep:
            continue
        key_text = key.strip()
        value_text = _strip_yaml_scalar(value)
        if key_text and value_text:
            repos[key_text] = value_text
    if not owner or not NAME_RE.fullmatch(owner) or ".." in owner:
        raise WakeError("fah.config.yml: owner отсутствует или невалиден")
    if not repos:
        raise WakeError("fah.config.yml: repos отсутствует или пуст")
    return {"owner": owner, "repos": repos}


def resolve_manage_repo(
    environ: Mapping[str, str] | None = None,
    config_path: str | os.PathLike[str] | None = None,
) -> str:
    """Полное имя manage-репо (owner/name) из env-оверрайда или конфига.

    Приоритет: ``HARNESS_MANAGE_REPO`` (полное owner/name — валидируется
    строго; иное имя — роль из fah.config.yml) → роль ``manage`` из
    ``fah.config.yml``. Литерала repo в коде нет.
    """
    env_map: Mapping[str, str] = os.environ if environ is None else environ
    raw = _env_text(env_map, ENV_MANAGE_REPO)
    if raw and "/" in raw:
        return validate_repo(raw)
    role = raw or MANAGE_ROLE
    if not NAME_RE.fullmatch(role) or ".." in role:
        raise WakeError(f"{ENV_MANAGE_REPO}: невалидная роль {_display(raw)}")
    path = Path(config_path) if config_path is not None else CONFIG_PATH
    cfg = _parse_identity(path)
    repos = cfg["repos"]
    name = repos.get(role)
    if not isinstance(name, str) or not NAME_RE.fullmatch(name) or ".." in name:
        raise WakeError(
            f"manage repo не разрешён: роль {role!r} отсутствует в fah.config.yml"
        )
    return validate_repo(f"{cfg['owner']}/{name}")


# --- HTTP dispatch -----------------------------------------------------------
def _effective_port(parts: urllib.parse.SplitResult) -> int | None:
    if parts.port is not None:
        return parts.port
    if parts.scheme == "https":
        return 443
    if parts.scheme == "http":
        return 80
    return None


def _same_origin(url_a: str, url_b: str) -> bool:
    a = urllib.parse.urlsplit(url_a)
    b = urllib.parse.urlsplit(url_b)
    return (a.scheme.lower(), (a.hostname or "").lower(), _effective_port(a)) == (
        b.scheme.lower(),
        (b.hostname or "").lower(),
        _effective_port(b),
    )


class _SameOriginRedirectHandler(urllib.request.HTTPRedirectHandler):
    """POST dispatch с Bearer: cross-origin редирект не уносит токен."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not _same_origin(req.full_url, newurl):
            return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_HTTP_OPENER = urllib.request.build_opener(_SameOriginRedirectHandler())


def _open(request: urllib.request.Request, timeout: float):
    """Opener для GitHub API; тесты могут патчить эту точку."""
    return _HTTP_OPENER.open(request, timeout=timeout)


def post_dispatch(
    target_repo: Any,
    token: Any,
    payload: Any,
    *,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    open_fn: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """POST ``/repos/{repo}/dispatches``; fail-soft словарь, без исключений.

    Результат: ``ok`` (True только при 2xx), ``skipped`` (нет токена),
    ``status`` (HTTP-код или None), ``error`` (redacted причина),
    ``target_repo``. Токен в результат/ошибки не попадает: тело ошибки и
    сырые исключения проходят redact с явным секретом до среза.
    """
    # Строгая проверка без strip: пробелы/переводы строк в target — отказ.
    repo = target_repo if isinstance(target_repo, str) else ""
    result: dict[str, Any] = {
        "ok": False,
        "skipped": False,
        "status": None,
        "error": "",
        "target_repo": repo,
    }
    try:
        validate_repo(repo)
    except WakeError:
        result["error"] = "repo: ожидается 'owner/name'"
        return result
    if not isinstance(payload, dict):
        result["error"] = "payload: ожидается объект"
        return result
    token_text = token.strip() if isinstance(token, str) else ""
    if not token_text:
        result["skipped"] = True
        result["error"] = "токен не задан — dispatch пропущен (fail-soft)"
        return result

    url = API_BASE.rstrip("/") + DISPATCH_PATH.format(repo=repo)
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token_text}",
            "Content-Type": "application/json",
            "User-Agent": "fah-connection-wake-train",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    opener = open_fn or _open
    try:
        with opener(request, timeout) as resp:
            # 204 No Content; тело читаем ограниченно и не логируем.
            resp.read(MAX_RESPONSE_BYTES)
            status = getattr(resp, "status", None)
            if status is None:
                status = resp.getcode()
            result["status"] = status
            if isinstance(status, int) and 200 <= status < 300:
                result["ok"] = True
            else:
                result["error"] = f"unexpected HTTP status {status!r}"
        return result
    except urllib.error.HTTPError as exc:
        body_text = ""
        try:
            raw = exc.read(MAX_RESPONSE_BYTES) or b""
            body_text = raw.decode("utf-8", "replace")
        except Exception:
            body_text = ""
        snippet = _safe_text(
            body_text, token=token_text, limit=MAX_ERROR_BODY_CHARS
        )
        result["status"] = exc.code
        result["error"] = _safe_text(
            f"HTTP {exc.code}: {snippet}".strip(),
            token=token_text,
            limit=MAX_ERROR_TEXT_CHARS,
        )
        return result
    except urllib.error.URLError as exc:
        reason = _safe_text(exc.reason, token=token_text)
        result["error"] = _safe_text(
            f"network error: {reason}", token=token_text
        )
        return result
    except Exception as exc:  # noqa: BLE001
        detail = _safe_text(str(exc), token=token_text)
        result["error"] = _safe_text(
            f"{type(exc).__name__}: {detail}", token=token_text
        )
        return result


def wake_train(
    repository: Any,
    pr: Any,
    head_sha: Any,
    *,
    manage_repo: Any,
    token: Any,
    workflow: Any = DEFAULT_WORKFLOW,
    run_id: Any = None,
    event_type: Any = PRODUCER_COMPLETE_EVENT,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    open_fn: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Валидировать payload и разбудить manage-репозиторий (fail-soft).

    Возвращает словарь с ``ok``/``skipped``/``status``/``error``/
    ``target_repo``/``payload``. Невалидный payload или repo → ``ok=False``
    без POST; отсутствие токена → ``skipped=True`` без POST.
    """
    repo = manage_repo.strip() if isinstance(manage_repo, str) else ""
    token_text = token.strip() if isinstance(token, str) else ""
    summary: dict[str, Any] = {
        "ok": False,
        "skipped": False,
        "status": None,
        "error": "",
        "target_repo": repo,
        "payload": None,
    }
    try:
        payload = build_dispatch_payload(
            repository=repository,
            pr=pr,
            head_sha=head_sha,
            workflow=workflow,
            run_id=run_id,
            event_type=event_type,
        )
    except WakeError as exc:
        summary["error"] = f"invalid payload: {_safe_text(exc, token=token_text)}"
        return summary
    summary["payload"] = payload
    try:
        post = post_dispatch(
            repo, token_text, payload, timeout=timeout, open_fn=open_fn
        )
    except Exception as exc:  # noqa: BLE001 — fail-soft по построению
        summary["error"] = _safe_text(
            f"dispatch error: {type(exc).__name__}: {exc}", token=token_text
        )
        return summary
    summary.update(post)
    return summary


def _timeout_from_env(environ: Mapping[str, str]) -> float:
    raw = _env_text(environ, ENV_TIMEOUT)
    if not raw:
        return DEFAULT_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_TIMEOUT_SECONDS
    if not math.isfinite(value) or value <= 0:
        return DEFAULT_TIMEOUT_SECONDS
    return min(value, MAX_TIMEOUT_SECONDS)


def _log_result(result: Mapping[str, Any], token: str) -> None:
    prefix = "[wake-train]"
    if result.get("ok"):
        payload = result.get("payload") or {}
        client = payload.get("client_payload") or {}
        head_sha = str(client.get("head_sha") or "")
        line = (
            f"{prefix} dispatched {payload.get('event_type', PRODUCER_COMPLETE_EVENT)} "
            f"-> {result.get('target_repo')} (HTTP {result.get('status')}): "
            f"repository={client.get('repository')} pr={client.get('pr')} "
            f"head_sha={head_sha[:12]} workflow={client.get('workflow', '')} "
            f"run_id={client.get('run_id', '')}"
        )
        print(_safe_text(line, token=token))
        return
    if result.get("skipped"):
        reason = str(result.get("error") or "токен не задан")
        line = f"{prefix} skipped: {reason}"
        if "fail-soft" not in reason:
            line += " (fail-soft)"
        print(_safe_text(line, token=token))
        return
    line = (
        f"{prefix} dispatch failed (fail-soft): "
        f"{result.get('error') or 'unknown error'}"
    )
    print(_safe_text(line, token=token), file=sys.stderr)


def _print_target(environ: Mapping[str, str] | None = None) -> int:
    try:
        target = resolve_manage_repo(environ)
    except Exception as exc:  # noqa: BLE001 — CLI-режим resolve, без секретов
        print(
            f"[wake-train] не удалось определить manage repo: {_safe_text(exc)}",
            file=sys.stderr,
        )
        return 1
    print(f"repo={target}")
    print(f"name={target.split('/', 1)[1]}")
    return 0


def _run_wake(environ: Mapping[str, str] | None = None) -> int:
    env = os.environ if environ is None else environ
    token = _env_text(env, ENV_TOKEN)
    if not token:
        # Секрет не задан (нет APP_ID/установки App) — тихий пропуск.
        print(
            "[wake-train] skipped: WAKE_TOKEN пуст (App-токен не создан/"
            "секрет недоступен) — пропуск (fail-soft)"
        )
        return 0
    try:
        target_repo = resolve_manage_repo(env)
    except Exception as exc:  # noqa: BLE001 — fail-soft
        print(
            f"[wake-train] manage repo не разрешён "
            f"({_safe_text(exc, token=token)}) — пропуск (fail-soft)"
        )
        return 0
    try:
        repository = _env_text(env, ENV_REPOSITORY)
        pr = _env_text(env, ENV_PR)
        head_sha = _env_text(env, ENV_HEAD_SHA)
        workflow = _env_text(env, ENV_WORKFLOW) or DEFAULT_WORKFLOW
        run_id_text = _env_text(env, ENV_RUN_ID)
        run_id: str | None = run_id_text or None
        event_type = _env_text(env, ENV_EVENT_TYPE) or PRODUCER_COMPLETE_EVENT
        timeout = _timeout_from_env(env)
    except Exception as exc:  # noqa: BLE001 — fail-soft
        print(
            f"[wake-train] пропуск: {_safe_text(exc, token=token)}"
        )
        return 0
    result = wake_train(
        repository,
        pr,
        head_sha,
        manage_repo=target_repo,
        token=token,
        workflow=workflow,
        run_id=run_id,
        event_type=event_type,
        timeout=timeout,
    )
    _log_result(result, token)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--print-target",
        action="store_true",
        help="вывести repo= и name= manage-репозитория (для resolve-шага)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI: fail-soft (всегда 0 в режиме wake; журнал redacted)."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.print_target:
        return _print_target()
    try:
        return _run_wake()
    except Exception as exc:  # noqa: BLE001 — fail-soft по построению
        print(f"[wake-train] fail-soft: {_safe_text(exc)}")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
