"""Миграция реестров (migrate.py): M1-M7.

M1 inline→v2, M2 идемпотентность, M3 без sha-map warning/strict, M4 дубли
name, M5 dry-run/force/atomic out, M6 core-v1 с локальным манифестом,
M7 битый манифест. Плюс detect_format и строгость repo-map/sha-map.
"""
from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import yaml

from fah_connection import migrate
from fah_connection.errors import RegistryValidationError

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


def inline_module(name: str, **changes: object) -> dict[str, object]:
    data: dict[str, object] = {
        "name": name,
        "kind": "workflow",
        "entrypoint": f"{name}/run.py",
        "subscribe": ["daily_digest"],
        "publish": [],
        "required_secrets": [],
        "healthcheck": {"type": "command", "argv": ["python3", "run.py", "--healthcheck"]},
        "enabled": True,
    }
    data.update(changes)
    return data


def inline_document(*entries: dict[str, object]) -> dict[str, object]:
    return {"version": 1, "modules": list(entries)}


def v1_entry(name: str, **changes: object) -> dict[str, object]:
    data: dict[str, object] = {
        "name": name,
        "repo": f"test/{name}",
        "manifest": f"modules/{name}/module.yml",
        "enabled": True,
    }
    data.update(changes)
    return data


def v1_document(*entries: dict[str, object]) -> dict[str, object]:
    return {"version": 1, "modules": list(entries)}


def v2_document(*entries: dict[str, object]) -> dict[str, object]:
    return {"version": 2, "modules": list(entries)}


class DetectFormatTest(unittest.TestCase):
    def test_known_formats(self) -> None:
        self.assertEqual(migrate.detect_format(v2_document()), migrate.FORMAT_V2)
        self.assertEqual(migrate.detect_format(v1_document(v1_entry("alpha"))), migrate.FORMAT_CORE_V1)
        self.assertEqual(migrate.detect_format(v1_document()), migrate.FORMAT_CORE_V1)
        self.assertEqual(
            migrate.detect_format(inline_document(inline_module("alpha"))), migrate.FORMAT_INLINE
        )

    def test_invalid_documents(self) -> None:
        for document in (
            {"version": 3, "modules": []},
            {"version": True, "modules": []},
            {"version": "2", "modules": []},
            {"version": None, "modules": []},
            {"modules": []},
            [],
        ):
            with self.subTest(document=document), self.assertRaises(RegistryValidationError):
                migrate.detect_format(document)  # type: ignore[arg-type]


class MigrateDocumentTest(unittest.TestCase):
    def test_m1_inline_to_v2(self) -> None:
        document = inline_document(
            inline_module("alpha"), inline_module("beta", enabled=False)
        )
        result = migrate.migrate_document(
            document,
            repo_map={"alpha": "test/alpha", "beta": "test/beta"},
            sha_map={"alpha": SHA, "beta": SHA2},
        )
        self.assertEqual(result.source_format, migrate.FORMAT_INLINE)
        self.assertTrue(result.changed)
        self.assertEqual(result.document["version"], 2)
        self.assertEqual(
            result.document["modules"],
            [
                {
                    "name": "alpha",
                    "repo": "test/alpha",
                    "manifest": "module.yml",
                    "sha": SHA,
                    "enabled": True,
                },
                {
                    "name": "beta",
                    "repo": "test/beta",
                    "manifest": "module.yml",
                    "sha": SHA2,
                    "enabled": False,
                },
            ],
        )
        # inline-поля манифеста не переезжают в v2: источник истины - module.yml.
        self.assertNotIn("entrypoint", result.document["modules"][0])
        self.assertTrue(any("inline-манифесты" in warning for warning in result.warnings))

    def test_m1_inline_requires_repo_map(self) -> None:
        with self.assertRaisesRegex(RegistryValidationError, "repo-map"):
            migrate.migrate_document(inline_document(inline_module("alpha")), sha_map={"alpha": SHA})

    def test_m1_inline_explicit_repo_and_manifest_are_kept(self) -> None:
        document = inline_document(
            inline_module("alpha", repo="given/repo", manifest="modules/a/module.yml")
        )
        result = migrate.migrate_document(document, sha_map={"alpha": SHA})
        self.assertEqual(result.document["modules"][0]["repo"], "given/repo")
        self.assertEqual(result.document["modules"][0]["manifest"], "modules/a/module.yml")

    def test_m2_v2_is_idempotent(self) -> None:
        document = v2_document(
            {"name": "alpha", "repo": "test/a", "manifest": "module.yml", "sha": SHA, "enabled": True}
        )
        result = migrate.migrate_document(document)
        self.assertEqual(result.document, document)
        self.assertFalse(result.changed)
        self.assertEqual(result.warnings, ())
        # sha-map не меняет уже канонический v2.
        self.assertEqual(migrate.migrate_document(document, sha_map={"alpha": SHA2}).document, document)

    def test_m2_migration_is_idempotent(self) -> None:
        first = migrate.migrate_document(
            inline_document(inline_module("alpha")),
            repo_map={"alpha": "test/a"},
            sha_map={"alpha": SHA},
        )
        second = migrate.migrate_document(first.document)
        self.assertEqual(second.document, first.document)
        self.assertFalse(second.changed)

    def test_m3_without_sha_map_warns_and_strict_fails(self) -> None:
        document = inline_document(inline_module("alpha"))
        soft = migrate.migrate_document(document, repo_map={"alpha": "test/a"})
        self.assertIsNone(soft.document["modules"][0].get("sha"))
        self.assertTrue(any("sha-map" in warning for warning in soft.warnings))
        with self.assertRaisesRegex(RegistryValidationError, "sha"):
            migrate.migrate_document(document, repo_map={"alpha": "test/a"}, strict=True)
        # no-op (пустой реестр) не считается «без sha».
        empty = migrate.migrate_document(inline_document())
        self.assertEqual(empty.warnings, ())

    def test_m3_partial_sha_map_warns_and_strict_fails(self) -> None:
        document = inline_document(inline_module("alpha"), inline_module("beta"))
        repo_map = {"alpha": "test/a", "beta": "test/b"}
        soft = migrate.migrate_document(document, repo_map=repo_map, sha_map={"alpha": SHA})
        self.assertTrue(any("beta" in warning for warning in soft.warnings))
        with self.assertRaises(RegistryValidationError):
            migrate.migrate_document(document, repo_map=repo_map, sha_map={"alpha": SHA}, strict=True)

    def test_m4_duplicate_name_is_an_error(self) -> None:
        document = inline_document(inline_module("alpha"), inline_module("alpha", enabled=False))
        with self.assertRaisesRegex(RegistryValidationError, "duplicate module name"):
            migrate.migrate_document(document, repo_map={"alpha": "test/a"})

    def test_m4_duplicate_source_after_migration_is_an_error(self) -> None:
        # Два inline-модуля одного репо без явных manifest'ов дают дубль (repo, manifest).
        document = inline_document(inline_module("alpha"), inline_module("beta"))
        with self.assertRaisesRegex(RegistryValidationError, "duplicate module source"):
            migrate.migrate_document(
                document, repo_map={"alpha": "test/bus", "beta": "test/bus"}, sha_map={"alpha": SHA, "beta": SHA2}
            )

    def test_inline_entry_values_are_strict(self) -> None:
        for change in (
            {"sha": SHA},
            {"enabled": "true"},
            {"manifest": "../module.yml"},
            {"unexpected": True},
        ):
            with self.subTest(change=change), self.assertRaises(RegistryValidationError):
                migrate.migrate_document(
                    inline_document(inline_module("alpha", **change)),
                    repo_map={"alpha": "test/a"},
                )

    def test_repo_map_and_sha_map_values_are_validated(self) -> None:
        document = inline_document(inline_module("alpha"))
        for repo_map in ({"alpha": "not-a-repo"}, {"Bad Name": "test/a"}, {"alpha": 42}):
            with self.subTest(repo_map=repo_map), self.assertRaises(RegistryValidationError):
                migrate.migrate_document(document, repo_map=repo_map)
        for sha_map in ({"alpha": "abc"}, {"alpha": "0" * 40}, {"alpha": 42}):
            with self.subTest(sha_map=sha_map), self.assertRaises(RegistryValidationError):
                migrate.migrate_document(
                    document, repo_map={"alpha": "test/a"}, sha_map=sha_map
                )


class MigrateRegistryTest(unittest.TestCase):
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

    def write_registry(self, document: object, name: str = "modules.json") -> Path:
        path = self.base / name
        path.write_text(json.dumps(document), encoding="utf-8")
        return path

    def test_m6_core_v1_with_local_manifest(self) -> None:
        path = self.write_registry(v1_document(v1_entry("sample")))
        result = migrate.migrate_registry(path, sha_map={"sample": SHA})
        self.assertEqual(result.source_format, migrate.FORMAT_CORE_V1)
        self.assertTrue(result.changed)
        self.assertEqual(
            result.document,
            v2_document(
                {
                    "name": "sample",
                    "repo": "test/sample",
                    "manifest": "modules/sample/module.yml",
                    "sha": SHA,
                    "enabled": True,
                }
            ),
        )

    def test_m6_core_v1_without_sha_map_warns(self) -> None:
        path = self.write_registry(v1_document(v1_entry("sample")))
        result = migrate.migrate_registry(path)
        self.assertIsNone(result.document["modules"][0].get("sha"))
        self.assertTrue(any("sha-map" in warning for warning in result.warnings))

    def test_m7_broken_manifest_is_an_error(self) -> None:
        (self.base / "modules" / "sample" / "module.yml").write_text(
            "name: sample\nentrypoint: run.py\n", encoding="utf-8"
        )
        path = self.write_registry(v1_document(v1_entry("sample")))
        with self.assertRaisesRegex(RegistryValidationError, "битый манифест"):
            migrate.migrate_registry(path)
        (self.base / "modules" / "sample" / "module.yml").unlink()
        with self.assertRaisesRegex(RegistryValidationError, "не найден"):
            migrate.migrate_registry(path)


class MigrateCliTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.registry = self.base / "modules.json"
        self.registry.write_text(
            json.dumps(inline_document(inline_module("alpha"), inline_module("beta"))),
            encoding="utf-8",
        )
        self.repo_map = self.base / "repo-map.json"
        self.repo_map.write_text(
            json.dumps({"alpha": "test/a", "beta": "test/b"}), encoding="utf-8"
        )
        self.sha_map = self.base / "sha-map.json"
        self.sha_map.write_text(json.dumps({"alpha": SHA, "beta": SHA2}), encoding="utf-8")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def run_cli(self, *args: str) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = migrate.main(["--registry", str(self.registry)] + list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def full_args(self) -> list[str]:
        return ["--repo-map", str(self.repo_map), "--sha-map", str(self.sha_map)]

    def test_m5_dry_run_does_not_write(self) -> None:
        out = self.base / "out.json"
        out.write_text("sentinel", encoding="utf-8")
        code, stdout, _ = self.run_cli(*self.full_args(), "--out", str(out), "--dry-run")
        self.assertEqual(code, 0)
        self.assertEqual(out.read_text(encoding="utf-8"), "sentinel")
        self.assertEqual(json.loads(stdout)["version"], 2)

    def test_m5_existing_out_requires_force(self) -> None:
        out = self.base / "out.json"
        out.write_text("sentinel", encoding="utf-8")
        code, _, stderr = self.run_cli(*self.full_args(), "--out", str(out))
        self.assertEqual(code, 2)
        self.assertIn("--force", stderr)
        self.assertEqual(out.read_text(encoding="utf-8"), "sentinel")

    def test_m5_force_replaces_atomically(self) -> None:
        out = self.base / "out.json"
        out.write_text("sentinel", encoding="utf-8")
        code, _, _ = self.run_cli(*self.full_args(), "--out", str(out), "--force")
        self.assertEqual(code, 0)
        document = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(document["version"], 2)
        self.assertEqual([item["name"] for item in document["modules"]], ["alpha", "beta"])
        # temp-файлы атомарной замены не остаются.
        self.assertEqual(list(self.base.glob(".out.json.*.tmp")), [])

    def test_cli_stdout_by_default(self) -> None:
        code, stdout, _ = self.run_cli(*self.full_args())
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout)["modules"][0]["repo"], "test/a")

    def test_cli_strict_without_sha_map_fails(self) -> None:
        code, _, stderr = self.run_cli("--repo-map", str(self.repo_map), "--strict")
        self.assertEqual(code, 2)
        self.assertIn("sha", stderr)

    def test_cli_invalid_registry_fails(self) -> None:
        self.registry.write_text("{not json", encoding="utf-8")
        code, _, stderr = self.run_cli()
        self.assertEqual(code, 2)
        self.assertIn("migrate:", stderr)


if __name__ == "__main__":
    unittest.main()
