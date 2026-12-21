"""Строгий формат modules.json: shape ядра, манифесты рядом, fail-closed."""
from __future__ import annotations

import errno
import json
import os
import tempfile
import threading
import tracemalloc
import unittest
from pathlib import Path
from unittest import mock

import yaml

from fah_connection.errors import RegistryValidationError
from fah_connection.modules import ModuleRegistry, validate_registry

ROOT = Path(__file__).resolve().parents[1]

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


class RepositoryRegistryTest(unittest.TestCase):
    def test_repository_registry_loads_all_modules(self) -> None:
        registry = ModuleRegistry.load(ROOT / "modules.json")
        self.assertEqual(
            {entry.name for entry in registry.entries},
            {"console", "telegram", "hello-export", "webhook-notify", "telegram-digest", "github-issue-sync"},
        )
        for entry in registry.entries:
            for secret_name in entry.module.required_secrets:
                self.assertRegex(secret_name, r"^[A-Z][A-Z0-9_]*$")
                self.assertNotIn("=", secret_name)
                self.assertNotIn(":", secret_name)
            self.assertTrue(entry.manifest_path.is_file())
            self.assertEqual(entry.manifest_path.parent, entry.module_dir)
        hello = next(entry for entry in registry.entries if entry.name == "hello-export")
        self.assertTrue(hello.effective_enabled)

    def test_t121_trio_enabled_flags_are_consistent_with_manifests(self) -> None:
        # Трио примеров T121 (#13 webhook-notify, #14 telegram-digest,
        # #15 github-issue-sync): флаг реестра и флаг манифеста не должны
        # расходиться незаметно - effective_enabled = registry AND manifest.
        registry = ModuleRegistry.load(ROOT / "modules.json")
        entries = {entry.name: entry for entry in registry.entries}
        expected = {
            # включён: готов к работе
            "webhook-notify": True,
            # намеренно выключен: дублировал бы сообщения telegram-коннектора
            # на том же чате (см. modules/telegram-digest/README.md)
            "telegram-digest": False,
            # включён: dry-run по умолчанию, live только при MODE=live
            "github-issue-sync": True,
        }
        for name, enabled in expected.items():
            entry = entries[name]
            self.assertEqual(entry.enabled, enabled, f"{name}: modules.json")
            self.assertEqual(entry.module.enabled, enabled, f"{name}: module.yml")
            self.assertEqual(entry.effective_enabled, enabled, f"{name}: effective_enabled")

    def test_registry_entries_have_exactly_the_canonical_keys(self) -> None:
        document = json.loads((ROOT / "modules.json").read_text(encoding="utf-8"))
        self.assertEqual(set(document), {"version", "modules"})
        for raw in document["modules"]:
            self.assertLessEqual(set(raw), {"name", "repo", "manifest", "enabled"})
            self.assertIn("name", raw)
            self.assertIn("repo", raw)


class RegistryStrictnessTest(unittest.TestCase):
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

    def document(self, **changes: object) -> dict[str, object]:
        entry: dict[str, object] = {
            "name": "sample",
            "repo": "test/sample",
            "manifest": "modules/sample/module.yml",
            "enabled": True,
        }
        entry.update(changes)
        return {"version": 1, "modules": [entry]}

    def validate(self, document: object):
        return validate_registry(document, registry_dir=self.base)  # type: ignore[arg-type]

    def test_valid_entry_is_loaded_with_its_manifest(self) -> None:
        entries = self.validate(self.document())
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].module.name, "sample")
        self.assertEqual(entries[0].module_dir, (self.base / "modules" / "sample").resolve())
        self.assertTrue(entries[0].effective_enabled)

    def test_root_and_entry_keys_are_strict(self) -> None:
        for document in (
            {"version": 1, "modules": [], "extra": True},
            {"version": 2, "modules": []},
            {"version": True, "modules": []},
            {"modules": "not-a-list"},
            self.document(extra="x"),
        ):
            with self.subTest(document=document), self.assertRaises(RegistryValidationError):
                self.validate(document)

    def test_entry_values_are_strict(self) -> None:
        for changes in (
            {"name": "Sample"},
            {"repo": "not-a-repo"},
            {"repo": "owner/../repo"},
            {"manifest": "../module.yml"},
            {"manifest": "/abs/module.yml"},
            {"manifest": "modules/sample/other.yml"},
            {"enabled": "true"},
        ):
            with self.subTest(changes=changes), self.assertRaises(RegistryValidationError):
                self.validate(self.document(**changes))

    def test_duplicate_names_and_manifests_are_rejected(self) -> None:
        first = self.document()["modules"][0]  # type: ignore[index]
        with self.assertRaises(RegistryValidationError):
            self.validate({"version": 1, "modules": [first, dict(first)]})
        with self.assertRaises(RegistryValidationError):
            self.validate({"version": 1, "modules": [first, dict(first, name="other")]})

    def test_missing_manifest_and_name_mismatch_are_rejected(self) -> None:
        with self.assertRaises(RegistryValidationError):
            self.validate(self.document(manifest="modules/absent/module.yml"))
        with self.assertRaises(RegistryValidationError):
            self.validate(self.document(name="other"))

    def test_manifest_outside_registry_directory_is_rejected(self) -> None:
        with self.assertRaises(RegistryValidationError):
            self.validate(self.document(manifest="../module.yml"))

    def test_duplicate_json_keys_are_rejected(self) -> None:
        path = self.base / "modules.json"
        path.write_text(
            '{"version": 1, "modules": [], "modules": []}', encoding="utf-8"
        )
        with self.assertRaises(RegistryValidationError):
            ModuleRegistry.load(path)

    def test_vendored_duplicate_repo_is_allowed(self) -> None:
        # Вендоринг нескольких модулей в репо шины: repo может повторяться,
        # name и manifest остаются уникальными (см. README).
        second = self.base / "modules" / "second"
        second.mkdir()
        (second / "run.py").write_text("print('ok')\n", encoding="utf-8")
        manifest = dict(MANIFEST, name="second")
        (second / "module.yml").write_text(
            yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8"
        )
        entries = self.validate({
            "version": 1,
            "modules": [
                {"name": "sample", "repo": "test/bus", "manifest": "modules/sample/module.yml"},
                {"name": "second", "repo": "test/bus", "manifest": "modules/second/module.yml"},
            ],
        })
        self.assertEqual(len(entries), 2)

    def test_huge_registry_is_rejected_without_buffering_it(self) -> None:
        # 1 МБ лимит должен действовать ДО чтения: sparse-файл 32 МБ не должен
        # оказаться в памяти целиком.
        path = self.base / "modules.json"
        with path.open("wb") as handle:
            handle.truncate(32 * 1024 * 1024)
        tracemalloc.start()
        try:
            with self.assertRaises(RegistryValidationError) as caught:
                ModuleRegistry.load(path)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertIn("larger than", str(caught.exception))
        self.assertLess(peak, 8 * 1024 * 1024)

    @unittest.skipUnless(hasattr(os, "mkfifo"), "mkfifo is POSIX-only")
    def test_fifo_registry_is_rejected_without_blocking(self) -> None:
        fifo = self.base / "modules.json"
        os.mkfifo(fifo)
        outcome: list[BaseException] = []

        def read() -> None:
            try:
                ModuleRegistry.load(fifo)
            except BaseException as exc:  # noqa: BLE001 - фиксируем любой исход
                outcome.append(exc)

        thread = threading.Thread(target=read, daemon=True)
        thread.start()
        thread.join(5)
        self.assertFalse(thread.is_alive(), "ModuleRegistry.load blocked on a FIFO")
        self.assertEqual(len(outcome), 1)
        self.assertIsInstance(outcome[0], RegistryValidationError)

    def test_directory_registry_is_rejected_as_non_regular(self) -> None:
        # S_ISREG-гейт: каталог не должен давать сырой IsADirectoryError.
        directory = self.base / "modules.json"
        directory.mkdir()
        with self.assertRaises(RegistryValidationError) as caught:
            ModuleRegistry.load(directory)
        self.assertIn("regular file", str(caught.exception))

    @unittest.skipUnless(os.path.exists("/dev/zero"), "/dev/zero is POSIX-only")
    def test_device_registry_is_rejected_as_non_regular(self) -> None:
        # /dev/zero бесконечен: без S_ISREG он выглядел бы просто «большим».
        with self.assertRaises(RegistryValidationError) as caught:
            ModuleRegistry.load("/dev/zero")
        self.assertIn("regular file", str(caught.exception))

    def test_read_error_is_wrapped_in_registry_validation_error(self) -> None:
        class EioHandle:
            def __init__(self, fd: int, mode: str) -> None:
                self._fd = fd

            def __enter__(self) -> "EioHandle":
                return self

            def __exit__(self, *exc: object) -> None:
                os.close(self._fd)

            def read(self, size: int) -> bytes:
                raise OSError(errno.EIO, "input/output error")

        path = self.base / "modules.json"
        path.write_text('{"version": 1, "modules": []}', encoding="utf-8")
        with mock.patch("fah_connection.modules.os.fdopen", EioHandle):
            with self.assertRaises(RegistryValidationError) as caught:
                ModuleRegistry.load(path)
        self.assertIn("cannot read registry", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
