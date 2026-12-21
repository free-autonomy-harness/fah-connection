"""examples/: контракт событий и офлайн-прогон рецепта telegram-digest."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from fah_connection.event_store import normalize_event
from fah_connection.modules import ModuleRegistry

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"
TELEGRAM_REGISTRY = EXAMPLES / "registries" / "telegram-digest" / "modules.json"


class ExampleEventsTest(unittest.TestCase):
    def test_every_example_normalizes_by_event_contract(self) -> None:
        files = sorted(EXAMPLES.glob("*.json"))
        self.assertTrue(files, "examples/*.json не найдены")
        for path in files:
            with self.subTest(path=path.name):
                event = normalize_event(json.loads(path.read_text(encoding="utf-8")))
                self.assertTrue(event["type"])
                self.assertTrue(event["id"])
                self.assertEqual(event["schema"], "fah-event/v1")

    def test_telegram_registry_enables_digest_and_excludes_telegram(self) -> None:
        # Блокер ревью: рецепт должен наполнять окно digest, а не активировать
        # обычный коннектор telegram (он ходит в api.telegram.org).
        registry = ModuleRegistry.load(TELEGRAM_REGISTRY)
        entries = {entry.name: entry for entry in registry.entries}
        self.assertEqual(set(entries), {"telegram-digest"})
        digest = entries["telegram-digest"]
        self.assertTrue(digest.effective_enabled)
        self.assertEqual(digest.manifest_path, TELEGRAM_REGISTRY.parent / "module.yml")
        self.assertEqual(digest.module.entrypoint, "run.py")

    def test_telegram_recipe_runs_offline_and_queues_window(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ)
            env.update(
                {
                    "TMPDIR": tmp,
                    "FAH_EVENT_STORE": str(Path(tmp) / "events.jsonl"),
                    "TELEGRAM_BOT_TOKEN": "123456:local",
                    "TELEGRAM_CHAT_ID": "42",
                }
            )
            completed = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "fah_connection.bus",
                    "--event",
                    str(EXAMPLES / "telegram_digest.json"),
                    "--registry",
                    str(TELEGRAM_REGISTRY),
                ],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertIn("telegram-digest: delivered", completed.stdout)
            self.assertNotIn("telegram:", completed.stdout)
            # Никаких сетевых попыток: коннектора telegram в реестре нет, окно
            # не флашится, отправка не вызывается.
            self.assertNotIn("HTTP", completed.stderr)
            self.assertNotIn("api.telegram.org", completed.stderr)
            state_files = list(Path(tmp).glob("fah-telegram-digest/state-*.json"))
            self.assertEqual(len(state_files), 1)
            document = json.loads(state_files[0].read_text(encoding="utf-8"))
            self.assertEqual(len(document["pending"]), 1)
            self.assertEqual(document["pending"][0]["type"], "agent_failed")


if __name__ == "__main__":
    unittest.main()
