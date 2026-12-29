#!/usr/bin/env python3
"""github-issue-sync: событие шины -> create/update issue в GitHub.

Дедуп по маркеру ``<!-- fah-issue-sync:key=<sha256> -->`` в теле issue,
идемпотентное обновление managed-блока (ручные правки вне блока сохраняются).
Dry-run по умолчанию и полностью офлайн: MODE=live только при явном значении.

Коды выхода entrypoint: 0 — доставлено, 3 — пропущено (не ошибка),
2 — невалидное событие/конфигурация.
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, TextIO

# Прямой запуск ``python3 github_issue_sync/sync.py``: каталог модуля и корень
# шины добавляем сами (шина и так передаёт их через PYTHONPATH).
_MODULE_DIR = Path(__file__).resolve().parents[1]
_BUS_ROOT = _MODULE_DIR.parents[1]
for _path in (_MODULE_DIR, _BUS_ROOT):
    if _path.is_dir() and str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from fah_connection.event_store import redact_text  # noqa: E402
from fah_connection.stdio import read_event_stdin  # noqa: E402

from github_issue_sync import github, render  # noqa: E402

TOKEN_ENV = "GITHUB_TOKEN"
REPO_ENV = "FAH_ISSUE_REPO"
MODE_ENV = "FAH_ISSUE_SYNC_MODE"
MODE_LIVE = "live"
MODE_DRY_RUN = "dry-run"
REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*$")

EXIT_OK = 0
EXIT_INVALID = 2
EXIT_SKIPPED = 3


@dataclass(frozen=True)
class Config:
    repo: str
    mode: str
    token: str


class ConfigError(ValueError):
    """Невалидная конфигурация модуля (не skip, а явная ошибка)."""


def utcnow() -> str:
    now = datetime.now(timezone.utc)
    return f"{now.strftime('%Y-%m-%dT%H:%M:%S')}.{now.microsecond // 1000:03d}Z"


def parse_mode(value: str | None) -> str:
    """live только при точном (после strip/lower) значении, иначе dry-run."""
    return MODE_LIVE if (value or "").strip().lower() == MODE_LIVE else MODE_DRY_RUN


def valid_repo(value: str) -> bool:
    return bool(REPO_RE.fullmatch(value)) and ".." not in value


def load_config(environ: Mapping[str, str] | None = None) -> Config:
    source = os.environ if environ is None else environ
    repo = str(source.get(REPO_ENV, "")).strip()
    if not valid_repo(repo):
        raise ConfigError(
            f"{REPO_ENV} must be owner/repo "
            "(letters, digits, '.', '_', '-'; no '..')"
        )
    return Config(
        repo=repo,
        mode=parse_mode(source.get(MODE_ENV)),
        token=str(source.get(TOKEN_ENV, "")),
    )


def _emit(text: str, *, token: str = "", stream: TextIO | None = None) -> None:
    """Любая свободная строка вывода проходит redaction известных секретов."""
    print(redact_text(text, [token] if token else []), file=stream or sys.stdout)


def _fail(text: str, *, token: str = "") -> None:
    _emit(text, token=token, stream=sys.stderr)


def read_event(stream: TextIO | None) -> dict[str, Any] | None:
    """Пустой stdin/terminal -> None (skip); не-JSON/не-объект -> ValueError.

    Размер stdin ограничен (fail-closed): превышение -> StdinEventTooLarge
    (подкласс ValueError), поэтому существующие обработчики ловят его как есть.
    """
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


def sync_issue(
    event: Mapping[str, Any],
    config: Config,
    *,
    transport: github.Transport | None = None,
    clock: Callable[[], str] = utcnow,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """Обработать событие; True — доставлено (или dry-run план), False — skip."""
    key = render.marker_key(event)
    marker = render.marker_line(key)
    title = render.issue_title(event)
    synced_at = clock()
    if config.mode != MODE_LIVE:
        _emit(
            f"[github-issue-sync] dry-run plan: repo={config.repo} key={key} "
            "action=would-create",
            token=config.token,
        )
        _emit(f"[github-issue-sync] title: {title}", token=config.token)
        return True
    if not config.token:
        _fail("[github-issue-sync] GITHUB_TOKEN is empty - skip", token=config.token)
        return False
    try:
        items = github.list_issues(
            config.repo, config.token, transport=transport, sleep=sleep
        )
        found = github.find_issue(items, marker)
        if found is None:
            issue = github.create_issue(
                config.repo,
                config.token,
                title,
                render.issue_body(event, synced_at=synced_at),
                marker=marker,
                transport=transport,
                sleep=sleep,
            )
            action = "recovered" if issue.get("recovered") else "created"
            _emit(
                f"[github-issue-sync] {action} issue #{issue.get('number')}",
                token=config.token,
            )
            return True
        number, old_body = found
        merged, changed = render.merge_managed(
            old_body, render.managed_block(event, synced_at=synced_at)
        )
        if not changed:
            _emit(f"[github-issue-sync] issue #{number}: noop", token=config.token)
            return True
        github.update_issue(
            config.repo,
            config.token,
            number,
            merged,
            transport=transport,
            sleep=sleep,
        )
        _emit(f"[github-issue-sync] updated issue #{number}", token=config.token)
        return True
    except github.ApiError as exc:
        # Только статус/причина: ни тела ответа, ни заголовков, ни токена.
        _fail(f"[github-issue-sync] API error {exc} - skip", token=config.token)
        return False


def consume(
    event: Mapping[str, Any],
    *,
    environ: Mapping[str, str] | None = None,
    transport: github.Transport | None = None,
    clock: Callable[[], str] = utcnow,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Exit-код обработки одного события (0/2/3)."""
    source = os.environ if environ is None else environ
    token = str(source.get(TOKEN_ENV, ""))
    try:
        config = load_config(source)
    except ConfigError as exc:
        _fail(f"[github-issue-sync] invalid configuration: {exc}", token=token)
        return EXIT_INVALID
    try:
        render.marker_key(event)
        # Lone-surrogate из JSON-escape не кодируется в UTF-8: иначе print/JSON
        # в dry-run/live падали сырым UnicodeEncodeError вместо invalid.
        for key, value in event.items():
            str(key).encode("utf-8")
            str(value).encode("utf-8")
    except (ValueError, UnicodeError) as exc:
        _fail(f"[github-issue-sync] invalid event: {exc}", token=token)
        return EXIT_INVALID
    delivered = sync_issue(
        event, config, transport=transport, clock=clock, sleep=sleep
    )
    return EXIT_OK if delivered else EXIT_SKIPPED


def healthcheck() -> bool:
    """Локальная проверка кода/констант: без env, секретов и сети."""
    try:
        key = render.marker_key({"id": "healthcheck"})
        block = render.managed_block({"id": "x", "type": "t", "title": "t"}, synced_at="t")
        merged, changed = render.merge_managed("", block)
        return (
            parse_mode("") == MODE_DRY_RUN
            and parse_mode("maybe") == MODE_DRY_RUN
            and parse_mode(" LIVE ") == MODE_LIVE
            and bool(render.KEY_RE.fullmatch(key))
            and key == render.marker_key({"id": "healthcheck"})
            and valid_repo("owner/repo")
            and not valid_repo("../escape")
            and callable(github.request)
            and changed
            and merged.rstrip().endswith(render.MANAGED_END)
        )
    except Exception:  # noqa: BLE001 - healthcheck fail-closed, без трассировки
        return False


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--healthcheck" in args:
        return EXIT_OK if healthcheck() else 1
    try:
        event = read_event(sys.stdin)
    except (json.JSONDecodeError, ValueError) as exc:
        _fail(f"[github-issue-sync] invalid event: {exc}")
        return EXIT_INVALID
    if event is None:
        _fail("[github-issue-sync] no event on stdin - skip")
        return EXIT_SKIPPED
    return consume(event)


if __name__ == "__main__":
    raise SystemExit(main())
