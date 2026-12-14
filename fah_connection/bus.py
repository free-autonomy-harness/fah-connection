#!/usr/bin/env python3
"""Event bus: сначала durable JSONL append, затем чтение и независимые consumers."""
from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from .event_store import (
    AppendResult,
    EventStore,
    EventStoreError,
    EventValidationError,
    default_store_path,
    event_identity,
)
from .modules import ModuleRegistry, ModuleResult, RegistryValidationError, default_registry_path


@dataclass(frozen=True)
class PublishResult:
    append: AppendResult
    modules: tuple[ModuleResult, ...]


class EventBus:
    """Шина не зависит от доступности отдельных модулей и реестра."""

    def __init__(
        self,
        store: EventStore | None = None,
        registry: ModuleRegistry | None = None,
        *,
        registry_path: str | os.PathLike[str] | None = None,
    ) -> None:
        self.store = store or EventStore()
        self.registry = registry
        self.registry_path = Path(registry_path) if registry_path is not None else default_registry_path()

    def _stored_event(self, appended: dict[str, Any]) -> dict[str, Any]:
        """Потребители получают объект, прочитанный обратно из event-store."""

        events = self.store.read_events()
        identity = event_identity(appended)
        if identity is not None:
            for event in reversed(events):
                if event_identity(event) == identity:
                    return event
        else:
            for event in reversed(events):
                if event == appended:
                    return event
        raise EventStoreError("appended event cannot be read back")

    def _load_registry(self) -> ModuleRegistry | None:
        if self.registry is not None:
            return self.registry
        try:
            self.registry = ModuleRegistry.load(self.registry_path)
        except (OSError, RegistryValidationError):
            return None
        return self.registry

    @staticmethod
    def _secret_values(registry: ModuleRegistry | None) -> tuple[str, ...]:
        """Значения required_secrets из окружения шины: для redaction в store."""

        if registry is None:
            return ()
        try:
            prepared = registry.prepare()
        except (Exception, SystemExit):
            # Сломанный манифест не должен блокировать append; имена секретов
            # неизвестного модуля всё равно не определить.
            return ()
        values: list[str] = []
        for item in prepared:
            for name in item.module.required_secrets:
                value = os.environ.get(name, "")
                if value.strip():
                    values.append(value)
        return tuple(values)

    def publish(self, payload: Mapping[str, Any]) -> PublishResult:
        # Реестр читается до append только чтобы знать имена секретов для
        # redaction; запись в store всё равно выполняется до вызова модулей.
        registry = self._load_registry()
        append = self.store.append(payload, secret_values=self._secret_values(registry))
        if not append.appended:
            return PublishResult(append, ())
        stored = self._stored_event(append.event)
        if registry is None:
            # Append уже завершён: сломанный реестр не откатывает и не блокирует событие.
            return PublishResult(append, (ModuleResult("registry", "invalid"),))
        try:
            results = registry.dispatch(stored)
        except (Exception, SystemExit):
            # Последний барьер для ошибки самого dispatcher, а не рабочего кода модуля.
            results = [ModuleResult("registry", "error")]
        return PublishResult(append, tuple(results))

    def publish_json(self, raw: str) -> PublishResult:
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise EventValidationError("EVENT_JSON must contain valid JSON") from exc
        if not isinstance(payload, dict):
            raise EventValidationError("EVENT_JSON must contain a JSON object")
        return self.publish(payload)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Append EVENT_JSON and dispatch stored event")
    parser.add_argument("--store", default=str(default_store_path()))
    parser.add_argument("--registry", default=str(default_registry_path()))
    args = parser.parse_args(argv)
    raw = os.environ.get("EVENT_JSON", "").strip()
    if not raw:
        print("EVENT_JSON is empty — skip", file=sys.stderr)
        return 0
    bus = EventBus(EventStore(args.store), registry_path=args.registry)
    try:
        result = bus.publish_json(raw)
    except (EventValidationError, EventStoreError, OSError) as exc:
        print(f"event rejected: {exc}", file=sys.stderr)
        return 2
    print(f"event-store: {'appended' if result.append.appended else 'duplicate'}")
    for module in result.modules:
        print(f"{module.module}: {module.status}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
