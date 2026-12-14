"""Шина: store-first, изолированный subprocess-модуль, env, дедуп, redaction."""
from __future__ import annotations

import io
import json
import os
import shlex
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from fah_connection import executor
from fah_connection.bus import EventBus
from fah_connection.event_store import EventStore, EventStoreError
from fah_connection.modules import ModuleRegistry

from support import (
    CRASH_SCRIPT,
    FLAKY_SCRIPT,
    LEAK_SCRIPT,
    RECORD_SCRIPT,
    ROOT,
    SLEEP_SCRIPT,
    UNHEALTHY_SCRIPT,
    registry_entry,
    write_module,
    write_registry,
)

EVENT = {
    "type": "daily_digest",
    "title": "FAH daily",
    "detail": "complete",
    "url": "https://example.com/run/1",
    "source": "daily",
}


class BusTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.store = EventStore(self.base / "events.jsonl")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def module(self, name: str = "probe", **kwargs: object) -> Path:
        kwargs.setdefault("subscribe", ("daily_digest",))
        return write_module(self.base, name, kwargs.pop("script", RECORD_SCRIPT), **kwargs)

    def registry(self, *entries: dict[str, object]) -> Path:
        return write_registry(self.base, list(entries))

    def publish(self, registry_path: Path, payload: dict[str, object] | None = None, env: dict | None = None):
        bus = EventBus(self.store, registry_path=registry_path)
        with mock.patch.dict(os.environ, env or {}, clear=False):
            return bus.publish(dict(payload or EVENT))

    @staticmethod
    def records(module_dir: Path) -> list[dict]:
        path = module_dir / "record.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


class StoreFirstTest(BusTestCase):
    def test_module_receives_the_stored_event_not_the_raw_payload(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        result = self.publish(
            registry_path,
            dict(EVENT, id="daily-1", extra="not-stored", TELEGRAM_BOT_TOKEN="leak"),
        )
        self.assertTrue(result.append.appended)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("probe", "delivered"),
        ])
        stored = self.store.read_events()
        self.assertEqual(len(stored), 1)
        received = self.records(module_dir)[0]["event"]
        self.assertEqual(received, stored[0])
        self.assertIn("received_at", received)
        self.assertNotIn("extra", received)
        self.assertNotIn("leak", json.dumps(received))

    def test_duplicate_event_without_id_is_deduped_by_canonical_id(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        payload = {"type": "daily_digest", "title": "one", "source": "daily"}
        first = self.publish(registry_path, payload)
        second = self.publish(registry_path, payload)
        self.assertTrue(first.append.appended)
        self.assertFalse(second.append.appended)
        # Результат первой доставки возвращается, но модуль не перезапускается.
        self.assertEqual(
            [(item.module, item.status) for item in second.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(len(self.records(module_dir)), 1)
        stored = self.store.read_events()
        self.assertEqual(len(stored), 1)
        self.assertTrue(stored[0]["id"].startswith("sha256:"))

    def test_read_back_error_after_append_still_dispatches(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        stderr = io.StringIO()
        with mock.patch.object(
            EventBus, "_stored_event", side_effect=EventStoreError("read boom")
        ), redirect_stderr(stderr):
            result = bus.publish(dict(EVENT, id="append-then-read-error"))
        self.assertTrue(result.append.appended)
        self.assertEqual(
            [(item.module, item.status) for item in result.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(self.records(module_dir)[0]["event"]["id"], "append-then-read-error")
        self.assertEqual(len(self.store.read_events()), 1)
        self.assertIn("read-back", stderr.getvalue())

    def test_duplicate_redelivers_only_modules_without_success(self) -> None:
        flaky_dir = self.module("flaky", script=FLAKY_SCRIPT)
        steady_dir = self.module("steady")
        registry_path = self.registry(registry_entry("flaky"), registry_entry("steady"))
        first = self.publish(registry_path, dict(EVENT, id="dup-1"))
        self.assertEqual(
            [(item.module, item.status) for item in first.modules],
            [("flaky", "error"), ("steady", "delivered")],
        )
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            second = self.publish(registry_path, dict(EVENT, id="dup-1"))
        self.assertFalse(second.append.appended)
        self.assertEqual(
            [(item.module, item.status) for item in second.modules],
            [("flaky", "delivered"), ("steady", "delivered")],
        )
        # steady уже получил success и не перезапускался; flaky до-доставлен.
        self.assertEqual(len(self.records(steady_dir)), 1)
        self.assertEqual(len(self.records(flaky_dir)), 1)
        self.assertIn("duplicate", stderr.getvalue())

    def test_duplicate_after_success_replays_without_running_modules(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        self.publish(registry_path, dict(EVENT, id="dup-2"))
        second = self.publish(registry_path, dict(EVENT, id="dup-2"))
        self.assertFalse(second.append.appended)
        self.assertEqual(
            [(item.module, item.status) for item in second.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(len(self.records(module_dir)), 1)

    def test_invalid_registry_does_not_rollback_append(self) -> None:
        result = self.publish(self.base / "absent.json")
        self.assertTrue(result.append.appended)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("registry", "invalid"),
        ])
        self.assertEqual(len(self.store.read_events()), 1)


class IsolationTest(BusTestCase):
    def test_disabled_module_is_not_run_and_does_not_block_others(self) -> None:
        disabled_dir = self.module("disabled")
        working_dir = self.module("working")
        registry_path = self.registry(
            registry_entry("disabled", enabled=False),
            registry_entry("working"),
        )
        result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("disabled", "disabled"),
            ("working", "delivered"),
        ])
        self.assertEqual(self.records(disabled_dir), [])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_crashing_module_is_isolated(self) -> None:
        self.module("crash", script=CRASH_SCRIPT)
        working_dir = self.module("working")
        registry_path = self.registry(registry_entry("crash"), registry_entry("working"))
        result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("crash", "error"),
            ("working", "delivered"),
        ])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_unhealthy_module_is_isolated(self) -> None:
        self.module("sick", script=UNHEALTHY_SCRIPT)
        working_dir = self.module("working")
        registry_path = self.registry(registry_entry("sick"), registry_entry("working"))
        result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("sick", "unhealthy"),
            ("working", "delivered"),
        ])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_timeout_is_isolated(self) -> None:
        self.module("slow", script=SLEEP_SCRIPT)
        working_dir = self.module("working")
        registry_path = self.registry(registry_entry("slow"), registry_entry("working"))
        with mock.patch.object(executor, "DISPATCH_TIMEOUT_SECONDS", 0.3):
            result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("slow", "timeout"),
            ("working", "delivered"),
        ])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_missing_secret_skips_only_that_module(self) -> None:
        secret_dir = self.module("secret", required_secrets=["FAH_TEST_MISSING_SECRET"])
        working_dir = self.module("working")
        registry_path = self.registry(registry_entry("secret"), registry_entry("working"))
        with mock.patch.dict(os.environ, {"FAH_TEST_MISSING_SECRET": ""}, clear=False):
            result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("secret", "missing-secrets"),
            ("working", "delivered"),
        ])
        self.assertEqual(self.records(secret_dir), [])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_non_subscribed_module_is_skipped(self) -> None:
        self.module("other", subscribe=("publish_dispatched",))
        registry_path = self.registry(registry_entry("other"))
        result = self.publish(registry_path)
        self.assertEqual(result.modules, ())

    def test_trailing_wildcard_subscription_matches(self) -> None:
        module_dir = self.module("wild", subscribe=("daily.*",))
        registry_path = self.registry(registry_entry("wild"))
        result = self.publish(registry_path, {"type": "daily.digest", "title": "x"})
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("wild", "delivered"),
        ])
        self.assertEqual(len(self.records(module_dir)), 1)


class EnvironmentTest(BusTestCase):
    def test_subprocess_gets_only_base_env_and_required_secrets(self) -> None:
        module_dir = self.module("env", required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("env"))
        parent = {
            "FAH_TEST_SECRET": "secret-value",
            "UNRELATED_VARIABLE": "must-not-leak",
            "FAH_EVENT_STORE": str(self.store.path),
            "TELEGRAM_BOT_TOKEN": "must-not-leak",
            "EVENT_JSON": "must-not-leak",
            "HOME": "/home/must-not-leak",
        }
        with mock.patch.dict(os.environ, parent, clear=False):
            self.publish(registry_path)
        environment = self.records(module_dir)[0]["env"]
        self.assertEqual(environment.get("FAH_TEST_SECRET"), "secret-value")
        self.assertIn("PATH", environment)
        self.assertIn("PYTHONPATH", environment)
        for leaked in (
            "UNRELATED_VARIABLE",
            "FAH_EVENT_STORE",
            "TELEGRAM_BOT_TOKEN",
            "EVENT_JSON",
            "HOME",
        ):
            self.assertNotIn(leaked, environment)

    def test_healthcheck_does_not_receive_required_secrets(self) -> None:
        probe = """\
import json
import os
import sys

if "--healthcheck" in sys.argv[1:]:
    with open("health-env.json", "w", encoding="utf-8") as handle:
        json.dump(dict(os.environ), handle)
    raise SystemExit(0)
raise SystemExit(0)
"""
        module_dir = self.module("probe", script=probe, required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("probe"))
        with mock.patch.dict(os.environ, {"FAH_TEST_SECRET": "secret-value"}, clear=False):
            self.publish(registry_path)
        health_env = json.loads((module_dir / "health-env.json").read_text(encoding="utf-8"))
        self.assertNotIn("FAH_TEST_SECRET", health_env)

    def test_secret_values_are_redacted_in_store_and_delivery(self) -> None:
        module_dir = self.module("env", required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("env"))
        with mock.patch.dict(os.environ, {"FAH_TEST_SECRET": "super-secret-value"}, clear=False):
            self.publish(registry_path, dict(EVENT, detail="token super-secret-value"))
        content = self.store.path.read_text(encoding="utf-8")
        self.assertNotIn("super-secret-value", content)
        received = self.records(module_dir)[0]["event"]
        self.assertEqual(received["detail"], "token ***")

    def test_secret_values_are_redacted_from_relayed_output(self) -> None:
        self.module("leaky", script=LEAK_SCRIPT, required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("leaky"))
        stdout = io.StringIO()
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, {"FAH_TEST_SECRET": "super-secret-value"}, clear=False), \
             redirect_stdout(stdout), redirect_stderr(stderr):
            result = self.publish(registry_path)
        self.assertEqual(result.modules[0].status, "delivered")
        output = stdout.getvalue() + stderr.getvalue()
        self.assertNotIn("super-secret-value", output)
        self.assertIn("***", output)


class HelloExportTest(BusTestCase):
    def test_hello_export_receives_event_and_writes_export_file(self) -> None:
        export_path = self.base / "export" / "hello.jsonl"
        with mock.patch.dict(
            os.environ, {"FAH_HELLO_EXPORT_OUT": str(export_path)}, clear=False
        ):
            bus = EventBus(self.store, registry_path=ROOT / "modules.json")
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                result = bus.publish(
                    {"type": "publish_dispatched", "title": "hello", "id": "hello-1",
                     "TELEGRAM_BOT_TOKEN": "must-not-leak"}
                )
        statuses = {item.module: item.status for item in result.modules}
        self.assertEqual(statuses["hello-export"], "delivered")
        # console тоже подписан и рендерит событие, telegram без секретов пропущен.
        self.assertEqual(statuses["console"], "delivered")
        self.assertEqual(statuses["telegram"], "missing-secrets")
        self.assertIn("[publish_dispatched] hello", stdout.getvalue())
        lines = export_path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 1)
        exported = json.loads(lines[0])
        self.assertEqual(exported["id"], "hello-1")
        self.assertEqual(exported["type"], "publish_dispatched")
        self.assertNotIn("must-not-leak", export_path.read_text(encoding="utf-8"))
        self.assertNotIn("must-not-leak", self.store.path.read_text(encoding="utf-8"))


class ModuleRegistryHealthTest(BusTestCase):
    def test_healthchecks_report_healthy_unhealthy_and_disabled(self) -> None:
        self.module("sick", script=UNHEALTHY_SCRIPT)
        self.module("working")
        self.module("off", enabled=False)
        registry_path = self.registry(
            registry_entry("sick"),
            registry_entry("working"),
            registry_entry("off"),
        )
        registry = ModuleRegistry.load(registry_path)
        statuses = {result.module: result.status for result in registry.healthchecks()}
        self.assertEqual(statuses, {
            "sick": "unhealthy",
            "working": "healthy",
            "off": "disabled",
        })


class ExecutorHealthcheckCommandTest(unittest.TestCase):
    """Строковая command-healthcheck не выполняется через shell."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.directory = Path(self.tempdir.name)
        (self.directory / "run.py").write_text(
            "import sys\n"
            "raise SystemExit(0 if sys.argv[1:] == ['--healthcheck'] else 1)\n",
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_simple_command_string_still_works(self) -> None:
        module = SimpleNamespace(
            healthcheck={
                "type": "command",
                "command": f"{shlex.quote(sys.executable)} run.py --healthcheck",
            }
        )
        self.assertTrue(executor.check_health(module, self.directory))

    def test_shell_metacharacters_are_literal_arguments_not_commands(self) -> None:
        pwned = self.directory / "pwned"
        module = SimpleNamespace(
            healthcheck={
                "type": "command",
                "command": (
                    f"{shlex.quote(sys.executable)} run.py --healthcheck; touch {pwned}"
                ),
            }
        )
        self.assertFalse(executor.check_health(module, self.directory))
        self.assertFalse(pwned.exists())


if __name__ == "__main__":
    unittest.main()
