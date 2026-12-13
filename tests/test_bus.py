"""Сквозной контракт шины: store -> consumers, идемпотентность и fail-soft."""
from __future__ import annotations

import io
import json
import sys
import tempfile
import types
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from fah_connection.bus import EventBus
from fah_connection.event_store import EventStore, EventValidationError
from fah_connection.modules import ModuleRegistry


def module_entry(name: str, *, enabled: bool = True) -> dict[str, object]:
    return {
        "name": name,
        "kind": "ui",
        "entrypoint": f"bus_{name}:consume",
        "subscribe": ["*"],
        "publish": [],
        "required_secrets": [],
        "healthcheck": f"bus_{name}:healthcheck",
        "enabled": enabled,
    }


def register(name: str, consume: object, healthcheck: object = lambda: True) -> None:
    module = types.ModuleType(f"bus_{name}")
    module.consume = consume  # type: ignore[attr-defined]
    module.healthcheck = healthcheck  # type: ignore[attr-defined]
    sys.modules[module.__name__] = module


class EventBusTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "events.jsonl"
        self.store = EventStore(self.path)
        self.payload = {
            "type": "daily_digest",
            "title": "FAH daily",
            "detail": "complete",
            "url": "https://example.com/run/1",
            "source": "daily",
            "id": "daily-1",
            "extra": "not-stored",
        }

    def tearDown(self) -> None:
        self.tempdir.cleanup()
        for name in list(sys.modules):
            if name.startswith("bus_"):
                del sys.modules[name]

    def test_append_happens_before_consumer_and_consumer_gets_stored_schema(self) -> None:
        observed: list[tuple[dict[str, object], int]] = []

        def consume(event: dict[str, object]) -> None:
            observed.append((event, len(self.store.read_events())))

        register("reader", consume)
        registry = ModuleRegistry.from_dict({"version": 1, "modules": [module_entry("reader")]})
        result = EventBus(self.store, registry).publish(self.payload)
        self.assertTrue(result.append.appended)
        self.assertEqual(len(observed), 1)
        event, lines_at_consume = observed[0]
        self.assertEqual(lines_at_consume, 1)
        self.assertEqual(event["source"], "daily")
        self.assertIn("received_at", event)
        self.assertNotIn("extra", event)
        self.assertNotIn("not-stored", self.path.read_text(encoding="utf-8"))

    def test_duplicate_is_not_dispatched_twice(self) -> None:
        consume = mock.Mock()
        register("reader", consume)
        registry = ModuleRegistry.from_dict({"version": 1, "modules": [module_entry("reader")]})
        bus = EventBus(self.store, registry)
        bus.publish(self.payload)
        second = bus.publish(self.payload)
        self.assertFalse(second.append.appended)
        self.assertEqual(second.modules, ())
        consume.assert_called_once()
        self.assertEqual(len(self.store.read_events()), 1)

    def test_broken_module_and_invalid_registry_do_not_rollback_append(self) -> None:
        def crash(event: dict[str, object]) -> None:
            raise RuntimeError("module unavailable")

        working = mock.Mock()
        register("broken", crash)
        register("working", working)
        registry = ModuleRegistry.from_dict(
            {"version": 1, "modules": [module_entry("broken"), module_entry("working")]}
        )
        result = EventBus(self.store, registry).publish(self.payload)
        self.assertEqual([item.status for item in result.modules], ["error", "delivered"])
        working.assert_called_once()
        self.assertEqual(len(self.store.read_events()), 1)

        second_store = EventStore(Path(self.tempdir.name) / "second.jsonl")
        result = EventBus(second_store, registry_path=Path(self.tempdir.name) / "absent.json").publish(
            dict(self.payload, id="daily-2")
        )
        self.assertTrue(result.append.appended)
        self.assertEqual(result.modules[0].status, "invalid")
        self.assertEqual(len(second_store.read_events()), 1)

    def test_disabled_module_does_not_block_console_or_append(self) -> None:
        disabled = mock.Mock()
        register("disabled", disabled)
        entries = [
            module_entry("disabled", enabled=False),
            {
                "name": "console",
                "kind": "ui",
                "entrypoint": "fah_connection.console:consume",
                "subscribe": ["*"],
                "publish": [],
                "required_secrets": [],
                "healthcheck": "fah_connection.console:healthcheck",
                "enabled": True,
            },
        ]
        registry = ModuleRegistry.from_dict({"version": 1, "modules": entries})
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            result = EventBus(self.store, registry).publish(self.payload)
        self.assertEqual([item.status for item in result.modules], ["disabled", "delivered"])
        disabled.assert_not_called()
        self.assertIn("[daily_digest] FAH daily", stdout.getvalue())
        self.assertEqual(len(self.store.read_events()), 1)

    def test_invalid_event_does_not_reach_modules_or_store(self) -> None:
        consume = mock.Mock()
        register("reader", consume)
        registry = ModuleRegistry.from_dict({"version": 1, "modules": [module_entry("reader")]})
        bus = EventBus(self.store, registry)
        with self.assertRaises(EventValidationError):
            bus.publish_json("{}")
        consume.assert_not_called()
        self.assertFalse(self.path.exists())


if __name__ == "__main__":
    unittest.main()
