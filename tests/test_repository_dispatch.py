"""Интеграционная проверка repository_dispatch → event-store → modules.

Использует ту же точку входа ``connectors.telegram.send.main`` с EVENT_JSON,
что и workflow, но подменяет реестр на временный модуль-эхо.
"""
from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from connectors.telegram import send  # noqa: E402
from fah_connection.event_store import EventStore  # noqa: E402

from support import registry_entry, write_module, write_registry  # noqa: E402

ECHO_SCRIPT = """\
import json
import sys

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
event = json.load(sys.stdin)
print(f"echo:{event.get('title')}")
with open("echo.jsonl", "a", encoding="utf-8") as handle:
    handle.write(json.dumps(event, ensure_ascii=False) + "\\n")
"""


class RepositoryDispatchIntegrationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.store_path = self.base / "events.jsonl"
        self.module_dir = write_module(
            self.base, "echo", ECHO_SCRIPT, subscribe=("publish_dispatched",)
        )
        self.registry_path = write_registry(self.base, [registry_entry("echo")])

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def run_dispatch(self, payload: dict[str, object]) -> tuple[str, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        environment = {
            "EVENT_JSON": json.dumps(payload),
            "FAH_EVENT_STORE": str(self.store_path),
            "FAH_MODULES": str(self.registry_path),
        }
        with mock.patch.dict(os.environ, environment, clear=False), \
             redirect_stdout(stdout), redirect_stderr(stderr):
            self.assertEqual(send.main(), 0)
        return stdout.getvalue(), stderr.getvalue()

    def echoed(self) -> list[dict]:
        path = self.module_dir / "echo.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def test_daily_publish_event_is_stored_then_module_consumes_it(self) -> None:
        payload = {
            "type": "publish_dispatched",
            "title": "[fain] #43",
            "detail": "success via minimax",
            "url": "https://example.com/run/43",
            "id": "publish-43",
            "run_id": "run-43",
            "source": "publish",
            "unexpected_secret": "must-not-be-stored",
        }
        stdout, stderr = self.run_dispatch(payload)
        stored = EventStore(self.store_path).read_events()
        content = self.store_path.read_text(encoding="utf-8")

        self.assertEqual(len(stored), 1)
        self.assertEqual(
            stored[0],
            {
                "schema": "fah-event/v1",
                "type": "publish_dispatched",
                "title": "[fain] #43",
                "detail": "success via minimax",
                "url": "https://example.com/run/43",
                "received_at": stored[0]["received_at"],
                "source": "publish",
                "id": "publish-43",
                "run_id": "run-43",
            },
        )
        self.assertEqual(self.echoed(), stored)
        self.assertIn("echo:[fain] #43", stdout)
        self.assertIn("appended", stderr)
        self.assertNotIn("must-not-be-stored", content)
        self.assertNotIn("must-not-be-stored", stdout + stderr)

    def test_duplicate_repository_dispatch_does_not_duplicate_store_or_delivery(self) -> None:
        payload = {
            "type": "publish_dispatched",
            "title": "[fain] #43",
            "id": "publish-43",
            "source": "publish",
        }
        self.run_dispatch(payload)
        self.run_dispatch(payload)
        self.assertEqual(len(EventStore(self.store_path).read_events()), 1)
        self.assertEqual(len(self.echoed()), 1)


if __name__ == "__main__":
    unittest.main()
