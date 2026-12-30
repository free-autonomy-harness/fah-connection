#!/usr/bin/env python3
"""Console-consumer FAH и генератор UI-view из канонического реестра модулей.

Два режима одной точки входа:

* ``python3 fah_connection/console.py`` (так его запускает шина) — читает
  одно событие из stdin и рендерит его; без stdin рендерит весь event-store;
* ``python3 fah_connection/console.py --view`` — печатает JSON-массив карточек
  модулей для UI (только имена секретов, без значений).
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Mapping

if __package__ in (None, ""):
    # Шина запускает этот файл как script: корень репозитория нужен для package-import.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fah_connection.event_store import EventStore, EventStoreError, default_store_path
from fah_connection.modules import (
    ModuleRegistry,
    RegistryValidationError,
    default_registry_path,
)

EXIT_SKIPPED = 3

# Одно событие шины - JSON-объект на несколько килобайт; лимит совпадает по
# значению с MAX_EVENT_FILE_BYTES ядра (bus.py) и DEFAULT_STDIN_LIMIT
# (stdio.py), но дублируется константой: чужие зоны в этом PR не трогаются.
MAX_STDIN_EVENT_BYTES = 1024 * 1024


class StdinEventTooLarge(ValueError):
    """Stdin превышает лимит размера - отказ до парсинга (fail-closed)."""


def render_event(event: Mapping[str, Any]) -> str:
    kind = str(event.get("type") or "event")
    title = str(event.get("title") or "").strip()
    detail = str(event.get("detail") or "").strip()
    url = str(event.get("url") or "").strip()
    parts = [f"[{kind}] {title}".strip()]
    if detail:
        parts.append(detail)
    if url:
        parts.append(url)
    return "\n".join(parts)


def consume(event: Mapping[str, Any]) -> bool:
    print(render_event(event), flush=True)
    return True


def healthcheck() -> bool:
    return True


def registry_view(registry: ModuleRegistry) -> list[dict[str, Any]]:
    """Массив карточек модулей для UI: реестр + манифест, без значений секретов."""

    view: list[dict[str, Any]] = []
    for entry in registry.entries:
        module = entry.module
        view.append(
            {
                "name": module.name,
                "kind": module.kind,
                "enabled": entry.effective_enabled,
                "repo": entry.repo,
                "manifest": entry.manifest,
                "subscribe": list(module.subscribe),
                "publish": list(module.publish),
                "required_secrets": list(module.required_secrets),
                "healthcheck": str(module.healthcheck.get("type", "")),
            }
        )
    return view


def read_stdin_event(limit: int = MAX_STDIN_EVENT_BYTES) -> dict[str, Any] | None:
    """Событие от шины (JSON в stdin) с лимитом размера; пустой stdin — None.

    Чтение ограничено limit+1 символом (текстовый слой, как в прежнем коде):
    память ограничена лимитом, даже если поток ещё растёт. Превышение лимита —
    StdinEventTooLarge с фиксированным сообщением, без дочитывания остатка
    и без эха содержимого (fail-closed; эталон: bus._read_event_file,
    stdio.read_event_stdin).
    """

    stream = sys.stdin
    if stream is None or stream.isatty():
        return None
    if limit <= 0:
        raise StdinEventTooLarge(f"stdin event limit must be positive, got {limit}")
    raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise StdinEventTooLarge(
            f"stdin event exceeds {limit} characters - rejected (fail-closed)"
        )
    raw = raw.strip()
    if not raw:
        return None
    try:
        event = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError("stdin event must contain valid JSON") from exc
    except (RecursionError, ValueError) as exc:
        # Глубокая вложенность / int > 4300 цифр: тот же контракт «valid JSON».
        raise ValueError("stdin event must contain valid JSON") from exc
    if not isinstance(event, dict):
        raise ValueError("stdin event must be a JSON object")
    try:
        # JSON-escape "\ud800" декодируется в lone-surrogate: печать/запись
        # упали бы UnicodeEncodeError; контракт event-store отвергает такой
        # вход до append (fail-closed, как EventStore._decode_event).
        json.dumps(event, ensure_ascii=False).encode("utf-8")
    except (RecursionError, UnicodeEncodeError) as exc:
        raise ValueError(
            "stdin event contains text that cannot be encoded as UTF-8"
        ) from exc
    return event


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Render FAH events or the module registry view")
    parser.add_argument("--store", default=str(default_store_path()))
    parser.add_argument("--registry", default=str(default_registry_path()))
    parser.add_argument("--view", action="store_true", help="print the UI view of modules.json")
    parser.add_argument("--healthcheck", action="store_true")
    args = parser.parse_args(argv)
    if args.healthcheck:
        return 0 if healthcheck() else 1
    if args.view:
        try:
            registry = ModuleRegistry.load(args.registry)
        except (OSError, RegistryValidationError) as exc:
            print(f"console cannot read registry: {exc}", file=sys.stderr)
            return 2
        print(json.dumps(registry_view(registry), ensure_ascii=False, indent=2))
        return 0
    try:
        event = read_stdin_event()
    except ValueError as exc:
        print(f"console: {exc}", file=sys.stderr)
        return 2
    if event is not None:
        return 0 if consume(event) else EXIT_SKIPPED
    try:
        events = EventStore(args.store).read_events()
    except (OSError, EventStoreError) as exc:
        print(f"console cannot read event-store: {exc}", file=sys.stderr)
        return 2
    for stored in events:
        consume(stored)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
