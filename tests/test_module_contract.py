"""Регрессия контракта модуля: шаблон modules/_template, гайд и манифесты."""
from __future__ import annotations

import json
import subprocess
import sys
import unittest
from pathlib import Path

from fah_connection.executor import check_health, run_entrypoint
from fah_connection.manifest import load_manifest
from fah_connection.modules import ModuleRegistry

ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = ROOT / "modules" / "_template"
GUIDE = ROOT / "docs" / "module-dev-guide.md"
EVENT = {"type": "daily_digest", "title": "template", "id": "template-1"}


class TemplateModuleTest(unittest.TestCase):
    def registry(self) -> ModuleRegistry:
        return ModuleRegistry.from_dict(
            {
                "version": 1,
                "modules": [
                    {
                        "name": "my-module",
                        "repo": "free-autonomy-harness/fah-connection",
                        "manifest": "modules/_template/module.yml",
                    }
                ],
            },
            registry_dir=ROOT,
        )

    def test_template_manifest_matches_the_contract(self) -> None:
        entry = self.registry().entries[0]
        module = entry.module
        self.assertEqual(module.name, "my-module")
        self.assertEqual(module.kind, "connector")
        self.assertEqual(module.entrypoint, "module.py")
        self.assertEqual(module.subscribe, ("daily_digest",))
        self.assertEqual(module.publish, ())
        self.assertEqual(module.required_secrets, ())
        self.assertEqual(module.healthcheck["type"], "command")
        self.assertTrue(entry.effective_enabled)

    def test_template_healthcheck_and_entrypoint_run(self) -> None:
        entry = self.registry().entries[0]
        self.assertTrue(check_health(entry.module, entry.module_dir))
        result = run_entrypoint(entry.module, entry.module_dir, EVENT)
        self.assertEqual(result.status, "delivered")
        self.assertIn("daily_digest", result.stdout)
        self.assertIn("template", result.stdout)

    def test_template_entrypoint_rejects_invalid_event(self) -> None:
        completed = subprocess.run(
            [sys.executable, "module.py"],
            cwd=TEMPLATE,
            input="not-json",
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(completed.returncode, 2)
        self.assertIn("invalid event JSON", completed.stderr)

    def test_template_entrypoint_skips_empty_stdin(self) -> None:
        # Пустой stdin — нет события: не delivered (exit 0), а skip (exit 3).
        completed = subprocess.run(
            [sys.executable, "module.py"],
            cwd=TEMPLATE,
            input="",
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(completed.returncode, 3)
        self.assertEqual(completed.stdout, "")
        self.assertIn("no event on stdin", completed.stderr)

    def test_template_entrypoint_huge_int_and_deep_json_are_errors_not_tracebacks(self) -> None:
        huge_int = "1" + "0" * 10000
        deep = '{"a":' * 120000 + "1" + "}" * 120000
        for payload in (huge_int, deep):
            with self.subTest(payload=payload[:20]):
                completed = subprocess.run(
                    [sys.executable, "module.py"],
                    cwd=TEMPLATE,
                    input=payload,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(completed.returncode, 2)
                self.assertNotIn("Traceback", completed.stderr)
                self.assertIn("invalid event JSON", completed.stderr)

    def test_template_entrypoint_surrogate_is_error_not_traceback(self) -> None:
        completed = subprocess.run(
            [sys.executable, "module.py"],
            cwd=TEMPLATE,
            input='{"type":"daily_digest","title":"\\ud800"}',
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(completed.returncode, 2)
        self.assertNotIn("Traceback", completed.stderr)
        self.assertIn("invalid event JSON", completed.stderr)

    def test_template_entrypoint_rejects_oversized_stdin(self) -> None:
        oversized = '{"title":"' + "x" * (1024 * 1024) + '"}'
        completed = subprocess.run(
            [sys.executable, "module.py"],
            cwd=TEMPLATE,
            input=oversized,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(completed.returncode, 2)
        self.assertIn("larger than", completed.stderr)
        self.assertNotIn("Traceback", completed.stderr)

    def test_template_is_not_registered_in_the_live_registry(self) -> None:
        document = json.loads((ROOT / "modules.json").read_text(encoding="utf-8"))
        manifests = [entry.get("manifest", "module.yml") for entry in document["modules"]]
        self.assertTrue(manifests)
        self.assertNotIn("modules/_template/module.yml", manifests)
        # Шаблон не живой модуль: его имя не должно появляться в реестре.
        names = [entry["name"] for entry in document["modules"]]
        self.assertNotIn("my-module", names)

    def test_template_readme_and_dev_guide_exist(self) -> None:
        self.assertTrue((TEMPLATE / "README.md").is_file())
        guide = GUIDE.read_text(encoding="utf-8")
        for needle in (
            "modules/_template",
            "fah_connection.manifest",
            "modules.json",
            "required_secrets",
            "healthcheck",
            "EVENT_JSON",
            "at-least-once",
        ):
            with self.subTest(needle=needle):
                self.assertIn(needle, guide)


class RepositoryManifestContractTest(unittest.TestCase):
    def test_every_repository_manifest_has_the_normalized_contract(self) -> None:
        manifests = sorted(
            path.relative_to(ROOT)
            for path in ROOT.rglob("module.y*ml")
            if ".git" not in path.parts and path.name in ("module.yml", "module.yaml")
        )
        self.assertGreaterEqual(len(manifests), 4)
        for relative in manifests:
            with self.subTest(manifest=str(relative)):
                document = load_manifest(ROOT / relative)
                self.assertEqual(
                    set(document),
                    {
                        "name",
                        "kind",
                        "entrypoint",
                        "enabled",
                        "subscribe",
                        "publish",
                        "required_secrets",
                        "healthcheck",
                    },
                )
                self.assertIn(document["healthcheck"]["type"], {"command", "http", "tcp"})


if __name__ == "__main__":
    unittest.main()
