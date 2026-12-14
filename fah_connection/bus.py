#!/usr/bin/env python3
"""Event bus: сначала durable JSONL append, затем чтение и независимые consumers."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Mapping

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
        values: list[str] = []
        for entry in registry.entries:
            for name in entry.module.required_secrets:
                value = os.environ.get(name, "")
                if value.strip():
                    values.append(value)
        return tuple(values)

    def publish(self, payload: Mapping[str, Any]) -> PublishResult:
        # Реестр читается до append только чтобы знать имена секретов для
        # redaction; запись в store всё равно выполняется до вызова модулей.
        registry = self._load_registry()
        append = self.store.append(payload, secret_values=self._secret_values(registry))
        try:
            modules = self._deliver(append, registry)
        except Exception as exc:  # noqa: BLE001 - после durable append наружу ничего не бросаем
            print(
                f"[bus] delivery failed after append: {exc.__class__.__name__}",
                file=sys.stderr,
            )
            modules = (ModuleResult("registry", "error"),)
        return PublishResult(append, modules)

    def _deliver(
        self, append: AppendResult, registry: ModuleRegistry | None
    ) -> tuple[ModuleResult, ...]:
        if append.appended:
            try:
                stored = self._stored_event(append.event)
            except EventStoreError:
                # Append уже durable: сбой read-back не отменяет доставку.
                stored = dict(append.event)
                print(
                    "[bus] read-back after append failed: dispatching appended event",
                    file=sys.stderr,
                )
        else:
            # Дубликат: append.event уже прочитан из store под lock.
            stored = dict(append.event)
            print(
                f"[bus] duplicate event {event_identity(stored)}: "
                "delivering to modules without success",
                file=sys.stderr,
            )
        with self._delivery_ledger(stored) as received:
            delivered = tuple(
                name for name, status in received.items() if status == "delivered"
            )
            results = self._dispatch(registry, stored, delivered)
            for result in results:
                received[result.module] = result.status
        return tuple(results)

    @staticmethod
    def _dispatch(
        registry: ModuleRegistry | None,
        event: Mapping[str, Any],
        delivered: tuple[str, ...] = (),
    ) -> list[ModuleResult]:
        if registry is None:
            return [ModuleResult("registry", "invalid")]
        try:
            return registry.dispatch(event, delivered=delivered)
        except (Exception, SystemExit):
            # Последний барьер для ошибки самого dispatcher, а не рабочего кода модуля.
            return [ModuleResult("registry", "error")]

    # --- delivery-ledger: какие модули уже получили success -----------------

    def _ledger_path(self, event: Mapping[str, Any]) -> Path | None:
        identity = event_identity(event)
        if identity is None:
            return None
        digest = hashlib.sha256(
            json.dumps(list(identity), ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        return Path(str(self.store.path) + ".delivery") / f"{digest}.json"

    @contextmanager
    def _delivery_ledger(self, event: Mapping[str, Any]) -> Iterator[dict[str, str]]:
        """Side-файл ``received_by`` под flock: успешная доставка не повторяется.

        Ошибка ledger не отменяет доставку: событие уходит всем модулям, как и
        без ledger (худший случай — повторная доставка при дубликате).
        """

        identity = event_identity(event)
        path = self._ledger_path(event)
        handle = None
        received: dict[str, str] = {}
        if path is not None:
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                handle = path.open("a+", encoding="utf-8")
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                handle.seek(0)
                content = handle.read()
                document = json.loads(content) if content.strip() else {}
                recorded = document.get("received_by") if isinstance(document, dict) else None
                if isinstance(recorded, dict):
                    received = {str(name): str(status) for name, status in recorded.items()}
            except (OSError, json.JSONDecodeError) as exc:
                print(
                    f"[bus] delivery ledger unavailable: {exc.__class__.__name__}",
                    file=sys.stderr,
                )
                if handle is not None:
                    handle.close()
                    handle = None
        snapshot = dict(received)
        try:
            yield received
        finally:
            if handle is not None:
                try:
                    if received != snapshot:
                        handle.seek(0)
                        handle.truncate()
                        json.dump(
                            {
                                "identity": list(identity or ()),
                                "received_by": received,
                            },
                            handle,
                            ensure_ascii=False,
                            sort_keys=True,
                        )
                        handle.write("\n")
                        handle.flush()
                        os.fsync(handle.fileno())
                except OSError as exc:
                    print(
                        f"[bus] delivery ledger not persisted: {exc.__class__.__name__}",
                        file=sys.stderr,
                    )
                finally:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                    handle.close()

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
