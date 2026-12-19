#!/usr/bin/env python3
"""Шаблон leaf-модуля шины FAH: consume(event) -> bool, healthcheck(), main().

Шина запускает этот файл изолированным subprocess-ом: cwd каталога модуля,
событие JSON-объектом в stdin, в окружении только базовые переменные и
значения объявленных required_secrets. Коды выхода: 0 - delivered,
3 - skipped (событие не наше, не ошибка), остальные - error.
"""
from __future__ import annotations

import json
import sys

EXIT_DELIVERED = 0
EXIT_ERROR = 2
EXIT_SKIPPED = 3


def consume(event: dict) -> bool:
    """Обработать событие; False = skip (exit 3), исключение = error."""
    print(f"event {event.get('type')!r}: {event.get('title', '')}")
    return True


def healthcheck() -> bool:
    """Быстрая проверка готовности без сети и без секретов."""
    return True


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--healthcheck" in args:
        return EXIT_DELIVERED if healthcheck() else 1
    raw = sys.stdin.read()
    try:
        event = json.loads(raw) if raw.strip() else {}
    except json.JSONDecodeError as exc:
        print(f"invalid event JSON: {exc}", file=sys.stderr)
        return EXIT_ERROR
    if not isinstance(event, dict):
        print("event must be a JSON object", file=sys.stderr)
        return EXIT_ERROR
    return EXIT_DELIVERED if consume(event) else EXIT_SKIPPED


if __name__ == "__main__":
    raise SystemExit(main())
