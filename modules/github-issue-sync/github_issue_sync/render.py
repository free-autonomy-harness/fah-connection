#!/usr/bin/env python3
"""Рендер issue: маркер дедупа, заголовок и managed-блок тела.

Текст события считается данными, не разметкой: значения схлопываются в одну
строку, ограничиваются по длине и не могут подменить служебные HTML-комментарии
(``<!--`` экранируется), поэтому маркер/границы блока всегда наши.

Пользовательские поля (type/title/detail/url/source/run_id) также
обезвреживаются от GitHub-разметки: ``<``/``>``/``&`` превращаются в HTML-
сущности (сырой HTML/``<img onerror>`` не исполняется), ``@`` разрывается
zero-width space (mention-ping ``@org/team`` не срабатывает), ``![``
обезвреживается (не вставляется картинка), а табуляция/переводы строк
схлопываются в пробел. Маркер и границы managed-блока формируются отдельно
и под экранирование не попадают.
"""
from __future__ import annotations

import hashlib
import re
from typing import Any, Mapping

MARKER_PREFIX = "<!-- fah-issue-sync:key="
MARKER_SUFFIX = " -->"
MARKER_TEMPLATE = MARKER_PREFIX + "{key}" + MARKER_SUFFIX
MARKER_RE = re.compile(r"<!-- fah-issue-sync:key=([0-9a-f]{32}) -->")
KEY_RE = re.compile(r"^[0-9a-f]{32}$")
MANAGED_BEGIN = "<!-- fah:managed:begin -->"
MANAGED_END = "<!-- fah:managed:end -->"
SYNCED_AT_PREFIX = "- synced_at: "
MAX_TITLE_CHARS = 240
MAX_FIELD_CHARS = 2000
MAX_KIND_CHARS = 64

_WHITESPACE = re.compile(r"\s+")
# Zero-width space разрывает mention-ping `@org/team`, оставаясь невидимым.
_AT_BREAK = "@\u200b"
# Порядок важен: `&` первым, иначе экранируем амперсанды своих же сущностей.
_HTML_ESCAPES = (("&", "&amp;"), ("<", "&lt;"), (">", "&gt;"))


def marker_key(event: Mapping[str, Any]) -> str:
    """Стабильный ключ дедупа: sha256 нормализованного id события, 32 hex."""
    value = event.get("id")
    if not isinstance(value, str) or not value.strip():
        raise ValueError("event id must be a non-empty string")
    return hashlib.sha256(value.strip().encode("utf-8")).hexdigest()[:32]


def marker_line(key: str) -> str:
    if not KEY_RE.fullmatch(key):
        raise ValueError("marker key must be 32 lowercase hex characters")
    return MARKER_TEMPLATE.format(key=key)


def one_line(value: Any, limit: int = MAX_FIELD_CHARS) -> str:
    """Однострочное безопасное представление значения события.

    Данные не должны исполняться как GitHub-разметка: HTML-сущности для
    ``&``/``<``/``>`` (включая ``<!--`` служебных комментариев), разрыв
    ``@`` zero-width space, обезвреженный image-синтаксис ``![``.
    Обычный текст без спецсимволов не меняется.
    """
    if value is None:
        return ""
    text = _WHITESPACE.sub(" ", str(value)).strip()
    for raw, escaped in _HTML_ESCAPES:
        text = text.replace(raw, escaped)
    # `![` -> `!` + zero-width space + `[`: markdown image/ссылка не строится.
    text = text.replace("![", "!\u200b[")
    # `@` разрывается ZWSP, чтобы `@org/team` не давал mention-ping.
    text = text.replace("@", _AT_BREAK)
    return text[:limit].strip()


def issue_title(event: Mapping[str, Any]) -> str:
    kind = one_line(event.get("type"), MAX_KIND_CHARS) or "event"
    title = one_line(event.get("title"), MAX_TITLE_CHARS)
    base = f"[FAH] {kind}: {title}" if title else f"[FAH] {kind}"
    return base[:MAX_TITLE_CHARS].strip()


def managed_content(event: Mapping[str, Any], *, synced_at: str) -> str:
    kind = one_line(event.get("type"), MAX_KIND_CHARS) or "event"
    title = one_line(event.get("title"), MAX_TITLE_CHARS) or "(no title)"
    lines = [f"## {kind}: {title}", ""]
    fields = (
        ("type", kind),
        ("title", title),
        ("detail", one_line(event.get("detail"))),
        ("url", one_line(event.get("url"))),
        ("source", one_line(event.get("source"), 200)),
        ("received_at", one_line(event.get("received_at"), 64)),
        ("run_id", one_line(event.get("run_id"), 64)),
    )
    for name, value in fields:
        if value:
            lines.append(f"- {name}: {value}")
    lines.append(f"{SYNCED_AT_PREFIX}{one_line(synced_at, 64)}")
    return "\n".join(lines)


def managed_block(event: Mapping[str, Any], *, synced_at: str) -> str:
    content = managed_content(event, synced_at=synced_at)
    return f"{MANAGED_BEGIN}\n{content}\n{MANAGED_END}"


def issue_body(event: Mapping[str, Any], *, synced_at: str) -> str:
    key = marker_key(event)
    return f"{marker_line(key)}\n{managed_block(event, synced_at=synced_at)}\n"


def _without_synced_at(text: str) -> str:
    """Содержимое блока без строки времени синхронизации (для noop-сравнения)."""
    return "\n".join(
        line for line in text.splitlines() if not line.startswith(SYNCED_AT_PREFIX)
    ).strip()


def merge_managed(old_body: str | None, new_block: str) -> tuple[str, bool]:
    """Заменить managed-блок в теле, сохранив всё вне него.

    Возвращает ``(body, changed)``. Если старое содержимое блока совпадает с
    новым кроме ``synced_at``, тело не меняется (changed=False) и PATCH не
    нужен: время синхронизации не создаёт ложных обновлений.
    """
    old = old_body or ""
    begin = old.find(MANAGED_BEGIN)
    end = old.find(MANAGED_END, begin + len(MANAGED_BEGIN)) if begin >= 0 else -1
    if begin >= 0 and end >= 0:
        current = old[begin : end + len(MANAGED_END)]
        if _without_synced_at(current) == _without_synced_at(new_block):
            return old, False
        merged = old[:begin] + new_block + old[end + len(MANAGED_END) :]
        return merged, merged != old
    if begin >= 0:
        # Оборванный блок (begin без end): хвост был managed-зоной, заменяем.
        old = old[:begin].rstrip("\n")
    separator = "" if not old else ("\n" if old.endswith("\n") else "\n\n")
    merged = old + separator + new_block + "\n"
    return merged, True
