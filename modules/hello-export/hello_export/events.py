#!/usr/bin/env python3
"""hello-export: эталонный модуль шины FAH (E2E-1).

Шина запускает этот файл изолированным subprocess-ом (``cwd`` каталога
модуля, событие в stdin, в env только ``required_secrets``). Модуль пишет
полученное событие строкой JSONL в ``FAH_HELLO_EXPORT_OUT`` и ничего не
знает про остальные модули: его падение не ломает шину.
"""
from __future__ import annotations

import json
import os
import stat
import sys
from pathlib import Path
from typing import Any, Mapping

# При direct-запуске скриптом (не через шину) корень шины отсутствует в path.
# hello_export/events.py -> parents[1]=hello-export, parents[3]=корень репо.
_BUS_ROOT = Path(__file__).resolve().parents[3]
if _BUS_ROOT.is_dir() and str(_BUS_ROOT) not in sys.path:
    sys.path.insert(0, str(_BUS_ROOT))

from fah_connection.stdio import read_event_stdin  # noqa: E402

OUT_ENV = "FAH_HELLO_EXPORT_OUT"
DEFAULT_OUT = Path("data") / "hello-export.jsonl"
EXIT_SKIPPED = 3


def output_path() -> Path:
    value = os.environ.get(OUT_ENV, "").strip()
    return Path(value) if value else DEFAULT_OUT


def consume(event: Mapping[str, Any]) -> bool:
    """Дописать событие в jsonl-экспорт; False при ошибке записи."""
    path = output_path()
    fd = -1
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(dict(event), ensure_ascii=False, sort_keys=True)
        # O_NOFOLLOW/O_NONBLOCK: symlink экспорта не должен писать в victim,
        # а FIFO под тем же именем не должен вешать модуль на open().
        flags = (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_APPEND
            | getattr(os, "O_NONBLOCK", 0)
            | getattr(os, "O_NOFOLLOW", 0)
        )
        fd = os.open(path, flags, 0o644)
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(f"not a regular file: {path}")
        with os.fdopen(fd, "a", encoding="utf-8") as handle:
            fd = -1
            handle.write(line + "\n")
            handle.flush()
            os.fsync(handle.fileno())
    except (OSError, TypeError, ValueError) as exc:
        # Событие уже нормализовано шиной: секретов в нём нет, путь безопасен.
        print(f"[hello-export] cannot export event to {path}: {exc}", file=sys.stderr)
        return False
    finally:
        if fd >= 0:
            os.close(fd)
    return True


def healthcheck() -> bool:
    """Локальная проверка: каталог экспорта существует или создаваем и доступен."""
    parent = output_path().parent
    probe = parent
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    return probe.is_dir() and os.access(probe, os.W_OK)


def read_event(stream: Any) -> dict[str, Any] | None:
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
        return 0 if healthcheck() else 1
    try:
        event = read_event(sys.stdin)
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"[hello-export] invalid event: {exc}", file=sys.stderr)
        return 2
    if event is None:
        print("[hello-export] no event on stdin — skip", file=sys.stderr)
        return EXIT_SKIPPED
    return 0 if consume(event) else EXIT_SKIPPED


if __name__ == "__main__":
    raise SystemExit(main())
