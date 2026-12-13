"""Интеграционная проверка repository_dispatch → event-store → consumers.

Тест использует тот же EVENT_JSON и entrypoint, что и workflow
`integrations / telegram`, но перенаправляет store/registry во временный каталог.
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


class RepositoryDispatchIntegrationTest(unittest.TestCase):
    def test_daily_publish_event_is_stored_then_console_and_telegram_consume_it(self) -> None:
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
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "events.jsonl"
            registry_path = Path(directory) / "modules.json"
            registry_path.write_text(
                json.dumps({
                    "version": 1,
                    "modules": [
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
                        {
                            "name": "telegram",
                            "kind": "connector",
                            "entrypoint": "connectors.telegram.send:deliver_event",
                            "subscribe": ["*"],
                            "publish": [],
                            "required_secrets": ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"],
                            "healthcheck": "connectors.telegram.send:healthcheck",
                            "enabled": True,
                        },
                    ],
                }),
                encoding="utf-8",
            )
            delivered: list[dict[str, object]] = []
            stdout = io.StringIO()
            stderr = io.StringIO()
            environment = {
                "TELEGRAM_BOT_TOKEN": "unit-test-token",
                "TELEGRAM_CHAT_ID": "unit-test-chat",
                "EVENT_JSON": json.dumps(payload),
                "FAH_EVENT_STORE": str(store_path),
                "FAH_MODULES": str(registry_path),
            }
            with mock.patch.dict(os.environ, environment, clear=False), \
                 mock.patch.object(send, "deliver_event", side_effect=delivered.append), \
                 redirect_stdout(stdout), redirect_stderr(stderr):
                self.assertEqual(send.main(), 0)
            stored = EventStore(store_path).read_events()
            content = store_path.read_text(encoding="utf-8")

        self.assertEqual(len(stored), 1)
        self.assertEqual(
            stored[0],
            {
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
        self.assertEqual(len(delivered), 1)
        self.assertEqual(delivered[0], stored[0])
        self.assertIn("[publish_dispatched] [fain] #43", stdout.getvalue())
        self.assertNotIn("must-not-be-stored", content)
        self.assertNotIn("unit-test-token", content)
        self.assertNotIn("unit-test-token", stdout.getvalue() + stderr.getvalue())

    def test_duplicate_repository_dispatch_does_not_duplicate_store_or_delivery(self) -> None:
        payload = {
            "type": "daily_digest",
            "title": "FAH daily",
            "id": "daily-1",
            "source": "daily",
        }
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "events.jsonl"
            registry_path = Path(directory) / "modules.json"
            registry_path.write_text(
                json.dumps({
                    "version": 1,
                    "modules": [{
                        "name": "telegram",
                        "kind": "connector",
                        "entrypoint": "connectors.telegram.send:deliver_event",
                        "subscribe": ["*"],
                        "publish": [],
                        "required_secrets": ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"],
                        "healthcheck": "connectors.telegram.send:healthcheck",
                        "enabled": True,
                    }],
                }),
                encoding="utf-8",
            )
            delivered = mock.Mock(return_value=True)
            environment = {
                "TELEGRAM_BOT_TOKEN": "unit-test-token",
                "TELEGRAM_CHAT_ID": "unit-test-chat",
                "EVENT_JSON": json.dumps(payload),
                "FAH_EVENT_STORE": str(store_path),
                "FAH_MODULES": str(registry_path),
            }
            with mock.patch.dict(os.environ, environment, clear=False), \
                 mock.patch.object(send, "deliver_event", delivered), \
                 redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                self.assertEqual(send.main(), 0)
                self.assertEqual(send.main(), 0)
            stored = EventStore(store_path).read_events()

        delivered.assert_called_once()
        self.assertEqual(len(stored), 1)


if __name__ == "__main__":
    unittest.main()
