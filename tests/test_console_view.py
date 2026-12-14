"""Console: рендер события из stdin и UI-view (массив) из реестра модулей."""
from __future__ import annotations

import io
import json
import sys
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest import mock

from fah_connection import console
from fah_connection.modules import ModuleRegistry

ROOT = Path(__file__).resolve().parents[1]
VIEW_KEYS = {
    "name",
    "kind",
    "enabled",
    "repo",
    "manifest",
    "sha",
    "source",
    "subscribe",
    "publish",
    "required_secrets",
    "healthcheck",
}


class ConsoleViewTest(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = ModuleRegistry.load(ROOT / "modules.json")

    def test_view_is_an_array_of_module_cards_from_registry(self) -> None:
        view = console.registry_view(self.registry)
        self.assertIsInstance(view, list)
        self.assertEqual([card["name"] for card in view], [
            "console",
            "telegram",
            "hello-export",
        ])
        for card in view:
            self.assertEqual(set(card), VIEW_KEYS)
            self.assertIn(card["healthcheck"], {"command", "http", "tcp"})
            self.assertIsInstance(card["enabled"], bool)
            self.assertTrue(card["repo"].count("/") == 1)
            self.assertIsNone(card["sha"])
            self.assertTrue(card["source"].endswith(card["manifest"]))
            for secret_name in card["required_secrets"]:
                self.assertRegex(secret_name, r"^[A-Z][A-Z0-9_]*$")

    def test_view_never_contains_secret_values(self) -> None:
        view = console.registry_view(self.registry)
        telegram = next(card for card in view if card["name"] == "telegram")
        self.assertEqual(
            telegram["required_secrets"], ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"]
        )
        text = json.dumps(view)
        self.assertNotIn("unit-test-token", text)

    def test_cli_view_prints_json_array(self) -> None:
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = console.main(["--view", "--registry", str(ROOT / "modules.json")])
        self.assertEqual(code, 0)
        view = json.loads(stdout.getvalue())
        self.assertEqual(len(view), 3)

    def test_cli_view_invalid_registry_is_fail_closed(self) -> None:
        stderr = io.StringIO()
        with redirect_stdout(io.StringIO()), mock.patch.object(sys, "stderr", stderr):
            code = console.main(["--view", "--registry", str(ROOT / "absent.json")])
        self.assertEqual(code, 2)
        self.assertIn("registry", stderr.getvalue())

    def test_stdin_event_is_rendered(self) -> None:
        event = {"type": "daily_digest", "title": "FAH daily", "detail": "ok"}
        stdout = io.StringIO()
        with mock.patch.object(sys, "stdin", StringIO(json.dumps(event))), \
             redirect_stdout(stdout):
            code = console.main([])
        self.assertEqual(code, 0)
        self.assertIn("[daily_digest] FAH daily", stdout.getvalue())
        self.assertIn("ok", stdout.getvalue())

    def test_invalid_stdin_event_is_rejected(self) -> None:
        with mock.patch.object(sys, "stdin", StringIO("[]")):
            self.assertEqual(console.main([]), 2)


if __name__ == "__main__":
    unittest.main()
