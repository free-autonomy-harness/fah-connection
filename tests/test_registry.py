"""Реестр модулей v2 (registry.py): строгий формат, sha-pin и v1-совместимость.

R1-R9 из спеки фазы B: v2 с sha и без, плохие repo/sha, sha в v1, версии
3/true/"2", неизвестные ключи и дубликаты JSON, дубли name/(repo,manifest),
два модуля одного репо, enabled строкой, traversal манифеста, inline-ошибка,
deprecation-warning для v1. Плюс интеграция: локальный загрузчик, memo
prepare, require-sha и CLI.
"""
from __future__ import annotations

import io
import json
import tempfile
import unittest
import warnings
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

import yaml

from fah_connection import modules as modules_module
from fah_connection.errors import RegistryValidationError
from fah_connection.modules import ModuleRegistry, validate_registry
from fah_connection.registry import RegistryEntry, load_registry, parse_registry

ROOT = Path(__file__).resolve().parents[1]
SHA = "0123456789abcdef0123456789abcdef01234567"
SHA2 = "fedcba9876543210fedcba9876543210fedcba98"

MANIFEST = {
    "name": "sample",
    "kind": "workflow",
    "entrypoint": "run.py",
    "enabled": True,
    "subscribe": ["daily_digest"],
    "publish": [],
    "required_secrets": [],
    "healthcheck": {"type": "command", "argv": ["python3", "run.py", "--healthcheck"]},
}


def entry(**changes: object) -> dict[str, object]:
    data: dict[str, object] = {
        "name": "sample",
        "repo": "test/sample",
        "manifest": "modules/sample/module.yml",
        "enabled": True,
    }
    data.update(changes)
    return data


def document(*entries: dict[str, object], version: object = 2) -> dict[str, object]:
    return {"version": version, "modules": list(entries)}


class RegistryDocumentTest(unittest.TestCase):
    """R1-R8: строгий разбор документа реестра."""

    def parse(self, doc: object):
        return parse_registry(doc)  # type: ignore[arg-type]

    def test_r1_v2_entry_with_sha(self) -> None:
        entries = self.parse(
            document(entry(manifest="modules/sample/module.yaml", sha=SHA, enabled=False))
        )
        self.assertEqual(len(entries), 1)
        parsed = entries[0]
        self.assertIsInstance(parsed, RegistryEntry)
        self.assertEqual(parsed.name, "sample")
        self.assertEqual(parsed.repo, "test/sample")
        self.assertEqual(parsed.manifest, "modules/sample/module.yaml")
        self.assertEqual(parsed.sha, SHA)
        self.assertFalse(parsed.enabled)
        self.assertEqual(parsed.version, 2)
        self.assertTrue(parsed.pinned)

    def test_r2_v2_entry_without_sha_uses_defaults(self) -> None:
        parsed = self.parse(document({"name": "sample", "repo": "test/sample"}))[0]
        self.assertEqual(parsed.manifest, "module.yml")
        self.assertIsNone(parsed.sha)
        self.assertTrue(parsed.enabled)
        self.assertFalse(parsed.pinned)

    def test_r3_bad_repo_is_rejected(self) -> None:
        for repo in (
            "not-a-repo",
            "owner/../repo",
            "/absolute/repo",
            "owner/repo/extra",
            "own er/repo",
            "owner/",
            "",
            42,
        ):
            with self.subTest(repo=repo), self.assertRaises(RegistryValidationError):
                self.parse(document(entry(repo=repo)))

    def test_r3_bad_sha_is_rejected(self) -> None:
        for sha in (
            "abc",
            "a" * 39,
            "a" * 41,
            "z" * 40,
            "0" * 40,  # all-zero запрещён
            " " + "a" * 40,
            123,
        ):
            with self.subTest(sha=sha), self.assertRaises(RegistryValidationError):
                self.parse(document(entry(sha=sha)))

    def test_r4_sha_in_v1_is_rejected(self) -> None:
        with self.assertRaisesRegex(RegistryValidationError, "version 2"):
            self.parse(document(entry(sha=SHA), version=1))

    def test_r5_version_must_be_the_integer_2(self) -> None:
        for version in (3, True, False, "2", 2.0, None, [2]):
            with self.subTest(version=version), self.assertRaises(RegistryValidationError):
                self.parse(document(version=version))

    def test_r6_unknown_keys_and_duplicate_json_keys(self) -> None:
        with self.assertRaises(RegistryValidationError):
            self.parse({"version": 2, "modules": [], "extra": True})
        with self.assertRaises(RegistryValidationError):
            self.parse(document(entry(extra="x")))
        with self.assertRaises(RegistryValidationError):
            self.parse({"version": 2, "modules": "not-a-list"})
        with tempfile.TemporaryDirectory() as tempdir:
            path = Path(tempdir) / "modules.json"
            path.write_text(
                '{"version": 2, "modules": [], "modules": []}', encoding="utf-8"
            )
            with self.assertRaises(RegistryValidationError):
                load_registry(path)

    def test_r7_duplicate_name_and_source_two_modules_one_repo(self) -> None:
        with self.assertRaisesRegex(RegistryValidationError, "duplicate module name"):
            self.parse(document(entry(), entry(manifest="other/module.yml")))
        with self.assertRaisesRegex(RegistryValidationError, "duplicate module source"):
            self.parse(document(entry(), entry(name="other")))
        # Два модуля одного репозитория разрешены при разных манифестах.
        entries = self.parse(
            document(entry(), entry(name="other", manifest="modules/other/module.yml"))
        )
        self.assertEqual(len(entries), 2)
        self.assertEqual({item.repo for item in entries}, {"test/sample"})

    def test_r8_enabled_must_be_bool_and_manifest_has_no_traversal(self) -> None:
        with self.assertRaises(RegistryValidationError):
            self.parse(document(entry(enabled="true")))
        for manifest in (
            "../module.yml",
            "a/../../module.yml",
            "/abs/module.yml",
            "./module.yml",
            "module.yml/",
            "modules/sample/module.txt",
            "modules//module.yml",
            "..\\module.yml",
        ):
            with self.subTest(manifest=manifest), self.assertRaises(RegistryValidationError):
                self.parse(document(entry(manifest=manifest)))

    def test_r9_inline_registry_is_rejected_at_runtime_with_migrator_hint(self) -> None:
        inline = {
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
                }
            ],
        }
        with tempfile.TemporaryDirectory() as tempdir:
            path = Path(tempdir) / "modules.json"
            path.write_text(json.dumps(inline), encoding="utf-8")
            with self.assertRaisesRegex(RegistryValidationError, "migrate"):
                ModuleRegistry.load(path)
        with self.assertRaisesRegex(RegistryValidationError, "migrate"):
            self.parse(inline)

    def test_r9_v1_emits_deprecation_warning(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            entries = self.parse(document(entry(), version=1))
        self.assertEqual(entries[0].version, 1)
        self.assertTrue(
            any(issubclass(item.category, DeprecationWarning) for item in caught),
            [str(item.message) for item in caught],
        )

    def test_uppercase_sha_is_normalized(self) -> None:
        parsed = self.parse(document(entry(sha=SHA.upper())))[0]
        self.assertEqual(parsed.sha, SHA)

    def test_as_dict_round_trip(self) -> None:
        parsed = self.parse(document(entry(sha=SHA)))[0]
        self.assertEqual(parsed.as_dict(), entry(sha=SHA))
        self.assertEqual(self.parse({"version": 2, "modules": [parsed.as_dict()]})[0], parsed)

    def test_missing_registry_file_is_rejected(self) -> None:
        with self.assertRaises(RegistryValidationError):
            load_registry(ROOT / "absent-modules.json")


class RepositoryRegistryTest(unittest.TestCase):
    def test_repository_registry_loads_all_modules(self) -> None:
        registry = ModuleRegistry.load(ROOT / "modules.json")
        self.assertEqual(
            [entry.name for entry in registry.entries],
            ["console", "telegram", "hello-export"],
        )
        prepared = registry.prepare()
        self.assertEqual([item.name for item in prepared], ["console", "telegram", "hello-export"])
        for item in prepared:
            for secret_name in item.module.required_secrets:
                self.assertRegex(secret_name, r"^[A-Z][A-Z0-9_]*$")
                self.assertNotIn("=", secret_name)
                self.assertNotIn(":", secret_name)
            self.assertTrue(item.manifest_path.is_file())
            self.assertEqual(item.manifest_path.parent, item.module_dir)
            self.assertEqual(item.source, str(item.manifest_path))
        hello = next(item for item in prepared if item.name == "hello-export")
        self.assertTrue(hello.effective_enabled)

    def test_registry_document_is_v2_with_canonical_keys(self) -> None:
        document = json.loads((ROOT / "modules.json").read_text(encoding="utf-8"))
        self.assertEqual(set(document), {"version", "modules"})
        self.assertEqual(document["version"], 2)
        for raw in document["modules"]:
            self.assertLessEqual(set(raw), {"name", "repo", "manifest", "sha", "enabled"})
            self.assertIn("name", raw)
            self.assertIn("repo", raw)


class RegistryManifestIntegrationTest(unittest.TestCase):
    """Загрузка локальных манифестов через loader, memo, require-sha и CLI."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        module_dir = self.base / "modules" / "sample"
        module_dir.mkdir(parents=True)
        (module_dir / "run.py").write_text("print('ok')\n", encoding="utf-8")
        (module_dir / "module.yml").write_text(
            yaml.safe_dump(MANIFEST, sort_keys=False), encoding="utf-8"
        )

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def validate(self, doc: object):
        return validate_registry(doc, registry_dir=self.base)  # type: ignore[arg-type]

    def test_valid_entry_is_loaded_with_its_manifest(self) -> None:
        entries = self.validate(document(entry()))
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].module.name, "sample")
        self.assertEqual(entries[0].module_dir, (self.base / "modules" / "sample").resolve())
        self.assertTrue(entries[0].effective_enabled)

    def test_missing_manifest_and_name_mismatch_are_rejected(self) -> None:
        with self.assertRaises(RegistryValidationError):
            self.validate(document(entry(manifest="modules/absent/module.yml")))
        with self.assertRaises(RegistryValidationError):
            self.validate(document(entry(name="other")))

    def test_manifest_outside_registry_directory_is_rejected(self) -> None:
        with self.assertRaises(RegistryValidationError):
            self.validate(document(entry(manifest="../module.yml")))

    def test_v1_local_manifest_still_works(self) -> None:
        path = self.base / "modules.json"
        path.write_text(json.dumps(document(entry(), version=1)), encoding="utf-8")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            registry = ModuleRegistry.load(path)
        prepared = registry.prepare()
        self.assertEqual(prepared[0].version, 1)
        self.assertEqual(prepared[0].module.name, "sample")

    def test_prepare_is_memoized(self) -> None:
        registry = ModuleRegistry.from_dict(document(entry()), registry_dir=self.base)
        local = registry.local_loader()
        calls: list[str] = []

        def counting(registry_entry):
            calls.append(registry_entry.name)
            return local(registry_entry)

        first = registry.prepare(counting)
        second = registry.prepare(counting)
        self.assertEqual(first, second)
        self.assertEqual(calls, ["sample"])
        self.assertEqual([item.name for item in registry.prepared], ["sample"])

    def test_dispatch_and_healthchecks_accept_loader(self) -> None:
        module_dir = self.base / "modules" / "sample"
        (module_dir / "run.py").write_text(
            "import sys\n"
            "if '--healthcheck' in sys.argv:\n"
            "    raise SystemExit(0)\n"
            "print('delivered')\n",
            encoding="utf-8",
        )
        registry = ModuleRegistry.from_dict(document(entry()), registry_dir=self.base)
        calls: list[str] = []
        local = registry.local_loader()

        def counting(registry_entry):
            calls.append(registry_entry.name)
            return local(registry_entry)

        event = {"type": "daily_digest", "title": "t"}
        results = registry.dispatch(event, loader=counting)
        self.assertEqual([result.status for result in results], ["delivered"])
        health = registry.healthchecks(loader=counting)
        self.assertEqual([result.status for result in health], ["healthy"])
        # memo: dispatch и healthchecks вместе загрузили модуль один раз.
        self.assertEqual(calls, ["sample"])

    def test_require_sha(self) -> None:
        registry = ModuleRegistry.from_dict(document(entry()), registry_dir=self.base)
        with self.assertRaisesRegex(RegistryValidationError, "require-sha"):
            registry.require_sha()
        pinned = ModuleRegistry.from_dict(
            document(entry(sha=SHA)), registry_dir=self.base
        )
        pinned.require_sha()
        disabled = ModuleRegistry.from_dict(
            document(entry(enabled=False)), registry_dir=self.base
        )
        disabled.require_sha()

    def test_cli_prepare_offline_and_require_sha(self) -> None:
        path = self.base / "modules.json"
        path.write_text(json.dumps(document(entry())), encoding="utf-8")
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = modules_module.main(
                ["--registry", str(path), "--prepare", "--offline"]
            )
        self.assertEqual(code, 0)
        self.assertIn("sample: version=2 sha=- source=", stdout.getvalue())
        stderr = io.StringIO()
        with redirect_stdout(io.StringIO()), redirect_stderr(stderr):
            code = modules_module.main(["--registry", str(path), "--require-sha"])
        self.assertEqual(code, 2)
        self.assertIn("require-sha", stderr.getvalue())

    def test_cli_default_reports_pinned_count(self) -> None:
        path = self.base / "modules.json"
        path.write_text(json.dumps(document(entry(sha=SHA))), encoding="utf-8")
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = modules_module.main(["--registry", str(path)])
        self.assertEqual(code, 0)
        self.assertIn("1 modules (1 pinned)", stdout.getvalue())


if __name__ == "__main__":
    unittest.main()
