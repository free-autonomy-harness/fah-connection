"""Изоляция исполнения модулей: env, таймауты, ack и устойчивость диспетчера."""
from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from fah_connection.executor import check_health, redact, run_entrypoint
from fah_connection.modules import ModuleRegistry
from support import (
    CRASH_SCRIPT,
    LEAK_SCRIPT,
    RECORD_SCRIPT,
    SLEEP_SCRIPT,
    UNHEALTHY_SCRIPT,
    registry_entry,
    write_module,
    write_registry,
)

EVENT = {"type": "daily_digest", "title": "example", "id": "example-1"}

SKIP_SCRIPT = """\
import sys

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
raise SystemExit(3)
"""

BINARY_SCRIPT = """\
import sys

sys.stdout.buffer.write(b"ok \\xff\\n")
"""

HEALTHCHECK_ENV_SCRIPT = """\
import json
import os

open("hc-env.json", "w", encoding="utf-8").write(json.dumps(dict(os.environ)))
raise SystemExit(0)
"""

HEALTHCHECK_STDIN_SCRIPT = """\
import sys

data = sys.stdin.read()
open("hc-stdin.txt", "w", encoding="utf-8").write(data)
raise SystemExit(0)
"""


class IsolationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def make_registry(self, specs: list[dict]) -> ModuleRegistry:
        entries = []
        for spec in specs:
            write_module(
                self.base,
                spec["name"],
                spec["script"],
                **spec.get("manifest", {}),
            )
            entries.append(registry_entry(spec["name"], **spec.get("entry", {})))
        write_registry(self.base, entries)
        return ModuleRegistry.load(self.base / "modules.json")

    @staticmethod
    def parent_env(**extra: str) -> dict[str, str]:
        env = {"PATH": os.environ.get("PATH", os.defpath)}
        env.update(extra)
        return env

    def test_entrypoint_env_is_minimal_and_has_only_declared_secrets(self) -> None:
        registry = self.make_registry([
            {
                "name": "recorder",
                "script": RECORD_SCRIPT,
                "manifest": {"required_secrets": ("FAH_TEST_SECRET",)},
            }
        ])
        entry = registry.entries[0]
        parent = self.parent_env(
            FAH_TEST_SECRET="hunter2",
            UNDECLARED_TOKEN="leak-me",
            EVENT_JSON=json.dumps(EVENT),
        )
        result = run_entrypoint(entry.module, entry.module_dir, EVENT, parent_env=parent)
        self.assertEqual(result.status, "delivered")
        record = json.loads(
            (entry.module_dir / "record.jsonl").read_text(encoding="utf-8").splitlines()[0]
        )
        env = record["env"]
        self.assertEqual(record["event"], EVENT)
        self.assertEqual(env.get("FAH_TEST_SECRET"), "hunter2")
        self.assertNotIn("UNDECLARED_TOKEN", env)
        self.assertNotIn("EVENT_JSON", env)
        self.assertIn("PATH", env)
        self.assertIn(str(entry.module_dir), env["PYTHONPATH"])

    def test_healthcheck_gets_no_secrets(self) -> None:
        registry = self.make_registry([
            {
                "name": "healthy",
                "script": HEALTHCHECK_ENV_SCRIPT,
                "manifest": {"required_secrets": ("FAH_TEST_SECRET",)},
            }
        ])
        entry = registry.entries[0]
        parent = self.parent_env(FAH_TEST_SECRET="hunter2", UNDECLARED_TOKEN="leak-me")
        self.assertTrue(check_health(entry.module, entry.module_dir, parent_env=parent))
        env = json.loads((entry.module_dir / "hc-env.json").read_text(encoding="utf-8"))
        self.assertNotIn("FAH_TEST_SECRET", env)
        self.assertNotIn("UNDECLARED_TOKEN", env)

    def test_healthcheck_stdin_is_closed(self) -> None:
        registry = self.make_registry([
            {"name": "healthy", "script": HEALTHCHECK_STDIN_SCRIPT}
        ])
        entry = registry.entries[0]
        self.assertTrue(check_health(entry.module, entry.module_dir, parent_env=self.parent_env()))
        self.assertEqual(
            (entry.module_dir / "hc-stdin.txt").read_text(encoding="utf-8"), ""
        )

    def test_entrypoint_timeout_is_a_status_not_an_exception(self) -> None:
        registry = self.make_registry([{"name": "slow", "script": SLEEP_SCRIPT}])
        entry = registry.entries[0]
        result = run_entrypoint(
            entry.module, entry.module_dir, EVENT, timeout=0.3, parent_env=self.parent_env()
        )
        self.assertEqual(result.status, "timeout")

    def test_skipped_exit_code_is_not_an_error(self) -> None:
        registry = self.make_registry([{"name": "skipper", "script": SKIP_SCRIPT}])
        entry = registry.entries[0]
        result = run_entrypoint(entry.module, entry.module_dir, EVENT, parent_env=self.parent_env())
        self.assertEqual(result.status, "skipped")

    def test_invalid_utf8_output_does_not_flip_delivery(self) -> None:
        registry = self.make_registry([{"name": "binary", "script": BINARY_SCRIPT}])
        entry = registry.entries[0]
        result = run_entrypoint(entry.module, entry.module_dir, EVENT, parent_env=self.parent_env())
        self.assertEqual(result.status, "delivered")
        self.assertTrue(result.stdout.startswith("ok "))
        self.assertIn("\ufffd", result.stdout)

    def test_crash_does_not_stop_the_next_module(self) -> None:
        registry = self.make_registry([
            {"name": "crasher", "script": CRASH_SCRIPT},
            {"name": "recorder", "script": RECORD_SCRIPT},
        ])
        results = registry.dispatch(EVENT, parent_env=self.parent_env())
        self.assertEqual(
            [(result.module, result.status) for result in results],
            [("crasher", "error"), ("recorder", "delivered")],
        )
        self.assertTrue((registry.entries[1].module_dir / "record.jsonl").is_file())

    def test_unexpected_dispatcher_error_is_isolated_per_module(self) -> None:
        registry = self.make_registry([
            {"name": "first", "script": RECORD_SCRIPT},
            {"name": "second", "script": RECORD_SCRIPT},
        ])

        def fake_check_health(module, directory, **kwargs):
            if module.name == "first":
                raise RuntimeError("dispatcher bug")
            return True

        with mock.patch("fah_connection.modules.check_health", fake_check_health):
            results = registry.dispatch(EVENT, parent_env=self.parent_env())
        self.assertEqual(
            [(result.module, result.status) for result in results],
            [("first", "error"), ("second", "delivered")],
        )

    def test_unhealthy_module_is_not_run(self) -> None:
        registry = self.make_registry([{"name": "sick", "script": UNHEALTHY_SCRIPT}])
        results = registry.dispatch(EVENT, parent_env=self.parent_env())
        self.assertEqual([result.status for result in results], ["unhealthy"])

    def test_missing_secret_skips_the_entrypoint(self) -> None:
        registry = self.make_registry([
            {
                "name": "needs-secret",
                "script": RECORD_SCRIPT,
                "manifest": {"required_secrets": ("MISSING_SECRET",)},
            }
        ])
        results = registry.dispatch(EVENT, parent_env=self.parent_env())
        self.assertEqual([result.status for result in results], ["missing-secrets"])
        self.assertFalse((registry.entries[0].module_dir / "record.jsonl").exists())

    def test_disabled_registry_entry_is_not_run(self) -> None:
        registry = self.make_registry([
            {"name": "off", "script": RECORD_SCRIPT, "entry": {"enabled": False}}
        ])
        results = registry.dispatch(EVENT, parent_env=self.parent_env())
        self.assertEqual([result.status for result in results], ["disabled"])
        self.assertFalse((registry.entries[0].module_dir / "record.jsonl").exists())

    def test_delivered_modules_are_not_rerun(self) -> None:
        registry = self.make_registry([{"name": "recorder", "script": RECORD_SCRIPT}])
        first = registry.dispatch(EVENT, parent_env=self.parent_env())
        self.assertEqual([result.status for result in first], ["delivered"])
        second = registry.dispatch(
            EVENT,
            parent_env=self.parent_env(),
            delivered=[result.module for result in first if result.status == "delivered"],
        )
        self.assertEqual([result.status for result in second], ["delivered"])
        lines = (
            (registry.entries[0].module_dir / "record.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        )
        self.assertEqual(len(lines), 1)

    def test_example_event_reaches_two_modules(self) -> None:
        registry = self.make_registry([
            {"name": "first", "script": RECORD_SCRIPT},
            {"name": "second", "script": RECORD_SCRIPT},
        ])
        results = registry.dispatch(EVENT, parent_env=self.parent_env())
        self.assertEqual([result.status for result in results], ["delivered", "delivered"])
        for entry in registry.entries:
            record = json.loads(
                (entry.module_dir / "record.jsonl").read_text(encoding="utf-8").splitlines()[0]
            )
            self.assertEqual(record["event"], EVENT)

    def test_wildcard_subscription(self) -> None:
        registry = self.make_registry([
            {
                "name": "telegram",
                "script": RECORD_SCRIPT,
                "manifest": {"subscribe": ("telegram.*",)},
            }
        ])
        results = registry.dispatch(
            {"type": "telegram.message"}, parent_env=self.parent_env()
        )
        self.assertEqual([result.status for result in results], ["delivered"])
        self.assertEqual(
            registry.dispatch({"type": "telegram"}, parent_env=self.parent_env()), []
        )

    def test_module_output_is_relayed_with_secrets_masked(self) -> None:
        registry = self.make_registry([
            {
                "name": "leaky",
                "script": LEAK_SCRIPT,
                "manifest": {"required_secrets": ("FAH_TEST_SECRET",)},
            }
        ])
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            results = registry.dispatch(
                EVENT, parent_env=self.parent_env(FAH_TEST_SECRET="hunter2")
            )
        self.assertEqual([result.status for result in results], ["delivered"])
        self.assertIn("stdout:***", out.getvalue())
        self.assertIn("stderr:***", err.getvalue())
        self.assertNotIn("hunter2", out.getvalue() + err.getvalue())

    def test_redact_masks_secret_values(self) -> None:
        self.assertEqual(redact("token=hunter2 ok", ["hunter2"]), "token=*** ok")
        self.assertEqual(redact("no secrets", []), "no secrets")


if __name__ == "__main__":
    unittest.main()
