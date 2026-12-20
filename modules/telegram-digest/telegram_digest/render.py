#!/usr/bin/env python3
"""MarkdownV2-рендер дайджеста: экранирование, группировка и жёсткая обрезка.

Всё, что пришло из события (type/title/detail/url), - данные, а не разметка:
каждая пользовательская строка проходит :func:`md_escape` до подстановки в
шаблон. Лимит длины - константа telegram-коннектора ``MAX_TEXT_LENGTH``.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

from connectors.telegram import send

PARSE_MODE = "MarkdownV2"
# Полный набор спецсимволов MarkdownV2 (включая обратный слэш) - из документации
# Telegram Bot API: экранируются backslash-ом.
MDV2_SPECIALS = frozenset("\\_*[]()~`>#+-=|{}.!")
TYPE_EMOJI = {
    "agent_failed": "❌",
    "daily_digest": "📊",
    "publish_dispatched": "🚀",
    "export_completed": "📦",
}
DEFAULT_EMOJI = "•"
MAX_ITEMS_PER_GROUP = 5


def md_escape(value: object) -> str:
    """Экранировать все спецсимволы MarkdownV2 в произвольной строке."""
    return "".join(
        f"\\{char}" if char in MDV2_SPECIALS else char for char in str(value)
    )


def _utc(epoch: float, pattern: str) -> str:
    return datetime.fromtimestamp(float(epoch), timezone.utc).strftime(pattern)


def _plural_events(count: int) -> str:
    if count % 10 == 1 and count % 100 != 11:
        return "событие"
    if count % 10 in (2, 3, 4) and count % 100 not in (12, 13, 14):
        return "события"
    return "событий"


def group_events(pending: Iterable[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Сгруппировать по type; внутри группы - по received_at (затем по id)."""
    groups: dict[str, list[dict[str, Any]]] = {}
    for item in pending:
        kind = str(item.get("type") or "event")
        groups.setdefault(kind, []).append(dict(item))
    for entries in groups.values():
        entries.sort(
            key=lambda item: (
                str(item.get("received_at") or ""),
                str(item.get("id") or ""),
            )
        )
    return groups


def render_digest(
    pending: Iterable[Mapping[str, Any]],
    *,
    window_started: float,
    now: float,
    max_length: int | None = None,
) -> str:
    """Собрать MarkdownV2-сообщение: шапка, группы, футер и обрезка."""
    limit = send.MAX_TEXT_LENGTH if max_length is None else max_length
    items = [dict(item) for item in pending]
    groups = group_events(items)
    lines = [
        f"📬 *FAH digest* · {md_escape(_utc(now, '%Y-%m-%d %H:%M UTC'))} · "
        f"{len(items)} {_plural_events(len(items))}",
        "",
    ]
    for kind in sorted(groups):
        entries = groups[kind]
        emoji = TYPE_EMOJI.get(kind, DEFAULT_EMOJI)
        lines.append(f"{emoji} *{md_escape(kind)}* \\({len(entries)}\\)")
        for item in entries[:MAX_ITEMS_PER_GROUP]:
            title = str(item.get("title") or item.get("type") or "event")
            lines.append(f"• {md_escape(title)}")
            detail = str(item.get("detail") or "").strip()
            if detail:
                lines.append(f"  {md_escape(detail)}")
            url = str(item.get("url") or "").strip()
            if url:
                lines.append(f"  {md_escape(url)}")
        hidden = len(entries) - MAX_ITEMS_PER_GROUP
        if hidden > 0:
            lines.append(f"  … и ещё {hidden}")
        lines.append("")
    lines.append(
        f"⏱ окно: {_utc(window_started, '%H:%M')}–{_utc(now, '%H:%M')} · "
        f"{len(items)} в очереди"
    )
    return _truncate("\n".join(lines), limit)


ELLIPSIS = "…"
_TOGGLE_MARKERS = frozenset("*_~`")
_OPENERS = {"[": "]", "(": ")"}
_CLOSERS = {closer: opener for opener, closer in _OPENERS.items()}


def _cut_at_boundary(text: str, budget: int) -> str:
    """Взять префикс до budget, по возможности по границе строки, затем слова."""
    if budget <= 0:
        return ""
    candidate = text[:budget]
    for separator in ("\n", " "):
        position = candidate.rfind(separator)
        if position >= max(1, budget // 2):
            return candidate[:position]
    return candidate


def _balance_markup(text: str) -> str:
    """Убрать непарные маркеры MarkdownV2, не увеличивая строку.

    Экранированные символы (``\\X``) не считаются разметкой. Пара понимается
    как в MarkdownV2: ``*``, ``_``, ``~`` и ``` `` ``` - парные переключатели,
    ``[``/``]`` и ``(``/``)`` - открывающая/закрывающая пара. Непарные маркеры
    (и открывающие, и закрывающие) удаляются: лимит длины сохраняется, а
    Telegram не получает невалидную разметку.
    """
    chunks: list[str] = []
    stack: list[tuple[str, int]] = []
    dropped: set[int] = set()
    i = 0
    while i < len(text):
        char = text[i]
        if char == "\\":
            if i + 1 < len(text):
                chunks.append(text[i : i + 2])
            else:
                dropped.add(len(chunks))
                chunks.append(char)
            i += 2
            continue
        if char in _TOGGLE_MARKERS:
            if stack and stack[-1][0] == char:
                stack.pop()
            else:
                stack.append((char, len(chunks)))
            chunks.append(char)
        elif char in _OPENERS:
            stack.append((char, len(chunks)))
            chunks.append(char)
        elif char in _CLOSERS:
            if stack and stack[-1][0] == _CLOSERS[char]:
                stack.pop()
                chunks.append(char)
            else:
                dropped.add(len(chunks))
                chunks.append(char)
        else:
            chunks.append(char)
        i += 1
    dropped.update(position for _, position in stack)
    return "".join(chunk for position, chunk in enumerate(chunks) if position not in dropped)


def _truncate(text: str, limit: int) -> str:
    """Обрезка до limit символов с '…' по границе строки/слова.

    Результат остаётся валидным MarkdownV2: висячий escape-слэш и непарные
    маркеры снимаются, чтобы Telegram не ответил 400 "can't parse entities"
    и дайджест не ретраился вечно.
    """
    if limit <= 0:
        return ""
    if len(text) <= limit:
        return text
    cut = _cut_at_boundary(text, limit - 1).rstrip()
    trailing_backslashes = len(cut) - len(cut.rstrip("\\"))
    if trailing_backslashes % 2:
        # Не оставляем непарный '\': он экранировал бы '…' вместо себя.
        cut = cut[:-1]
    return _balance_markup(cut) + ELLIPSIS
