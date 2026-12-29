"""Ограниченное чтение события из stdin для entrypoint-модулей.

Шина подаёт событие JSON-объектом в stdin (см. ``fah_connection.executor``).
Модули, запущенные вручную или из чужой обвязки, не могут доверять размеру
входа: гигантский stdin без лимита приводит к исчерпанию памяти. Ядро решает
это для файлов событий (``bus._read_event_file`` с MAX_EVENT_FILE_BYTES);
здесь тот же fail-closed принцип для stdin: read(limit+1) - память ограничена
лимитом даже для конвейера, превышение - явный отказ без эха содержимого.
"""
from __future__ import annotations

import sys
from typing import Any

# Одно событие шины - JSON-объект на несколько килобайт; лимит совпадает по
# значению с MAX_EVENT_FILE_BYTES ядра, но дублируется константой: bus.py в
# зоне другого PR и не должен импортироваться модулями ради неё.
DEFAULT_STDIN_LIMIT = 1024 * 1024

# Сентинел: stream не передан - читаем sys.stdin; явный None означает
# "потока нет" и ведёт к skip (пустая строка), как в прежнем коде модулей.
_UNSET: Any = object()


class StdinEventTooLarge(ValueError):
    """Stdin превышает лимит размера - отказ до парсинга (fail-closed)."""


def read_event_stdin(
    stream: Any = _UNSET, limit: int = DEFAULT_STDIN_LIMIT
) -> str:
    """Прочитать stdin с лимитом размера; строка без крайних пробелов.

    Чтение ограничено limit+1 байтом (бинарный слой ``.buffer``) или limit+1
    символом (текстовый фоллбэк для подмен stream в тестах): память ограничена
    лимитом, даже если поток ещё растёт. Превышение лимита -> StdinEventTooLarge
    с фиксированным сообщением, без дочитывания остатка и без эха содержимого.
    """
    if stream is _UNSET:
        stream = sys.stdin
    if stream is None or stream.isatty():
        return ""
    if limit <= 0:
        raise StdinEventTooLarge(f"stdin event limit must be positive, got {limit}")
    binary = getattr(stream, "buffer", None)
    if binary is not None:
        raw = binary.read(limit + 1)
        if len(raw) > limit:
            raise StdinEventTooLarge(
                f"stdin event exceeds {limit} bytes - rejected (fail-closed)"
            )
        try:
            return raw.decode("utf-8").strip()
        except UnicodeDecodeError as exc:
            raise ValueError(f"stdin event is not UTF-8: {exc}") from exc
    raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise StdinEventTooLarge(
            f"stdin event exceeds {limit} characters - rejected (fail-closed)"
        )
    return raw.strip()
