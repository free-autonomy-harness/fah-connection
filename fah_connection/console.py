#!/usr/bin/env python3
"""Минимальный console-consumer: читает только нормализованный event-store."""
from __future__ import annotations

import argparse
import sys
from typing import Any, Mapping

from .event_store import EventStore, EventStoreError, default_store_path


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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Render events from the FAH JSONL event-store")
    parser.add_argument("--store", default=str(default_store_path()))
    args = parser.parse_args(argv)
    try:
        events = EventStore(args.store).read_events()
    except (OSError, EventStoreError) as exc:
        print(f"console cannot read event-store: {exc}", file=sys.stderr)
        return 2
    for event in events:
        consume(event)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
