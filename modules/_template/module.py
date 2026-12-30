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
# Вход ограничен 1 MiB: без лимита модуль может читать stdin бесконечно.
MAX_INPUT_BYTES = 1024 * 1024


def consume(event: dict) -> bool:
    """Обработать событие; False = skip (exit 3), исключение = error."""
    print(f"event {event.get('type')!r}: {event.get('title', '')}")
    return True


def healthcheck() -> bool:
    """Быстрая проверка готовности без сети и без секретов."""
    return True


def read_event_stdin(limit: int = MAX_INPUT_BYTES) -> str:
    """Прочитать stdin не больше ``limit`` байт; превышение — ValueError."""
    stream = getattr(sys.stdin, "buffer", None)
    if stream is not None:
        raw = stream.read(limit + 1)
        if len(raw) > limit:
            raise ValueError(f"event JSON larger than {limit} bytes")
        return raw.decode("utf-8", errors="replace")
    raw_text = sys.stdin.read(limit + 1)  # pragma: no cover - только для StringIO
    if len(raw_text) > limit:
        raise ValueError(f"event JSON larger than {limit} bytes")
    return raw_text


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--healthcheck" in args:
        return EXIT_DELIVERED if healthcheck() else 1
    try:
        raw = read_event_stdin()
    except ValueError as exc:
        print(f"invalid event stdin: {exc}", file=sys.stderr)
        return EXIT_ERROR
    if not raw.strip():
        # Пустой stdin — события нет: это не доставка (контракт: exit 3).
        print("no event on stdin", file=sys.stderr)
        return EXIT_SKIPPED
    try:
        event = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        # ValueError покрывает JSONDecodeError и огромные int (лимит цифр),
        # RecursionError — глубоко вложенный JSON.
        print(f"invalid event JSON: {type(exc).__name__}", file=sys.stderr)
        return EXIT_ERROR
    if not isinstance(event, dict):
        print("event must be a JSON object", file=sys.stderr)
        return EXIT_ERROR
    try:
        # JSON-escape "\ud800" декодируется в lone-surrogate: печать события
        # упала бы UnicodeEncodeError traceback'ом, а не fail-closed exit 2.
        json.dumps(event, ensure_ascii=False).encode("utf-8")
    except (RecursionError, UnicodeEncodeError) as exc:
        print(
            f"invalid event JSON: {type(exc).__name__}", file=sys.stderr
        )
        return EXIT_ERROR
    return EXIT_DELIVERED if consume(event) else EXIT_SKIPPED


if __name__ == "__main__":
    raise SystemExit(main())
