#!/usr/bin/env python3
"""Entrypoint примера: настоящий telegram-digest без боевых манифестов.

Рядом лежит копия манифеста с ``enabled: true`` (``module.yml``), но код не
дублируется: этот файл добавляет настоящий модуль в ``sys.path`` и вызывает
его ``main()``. Реестр примера (``modules.json``) содержит только
telegram-digest, поэтому коннектор telegram не запускается и сетевых
запросов нет.
"""
from __future__ import annotations

import sys
from pathlib import Path

MODULE_ROOT = Path(__file__).resolve().parents[3] / "modules" / "telegram-digest"
if str(MODULE_ROOT) not in sys.path:
    sys.path.insert(0, str(MODULE_ROOT))

from telegram_digest.digest import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
