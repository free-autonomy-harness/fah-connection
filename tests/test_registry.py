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

from fah_connection.bus import EventBus
from fah_connection.errors import RegistryValidationError
from fah_connection.event_store import EventStore
from fah_connection.modules import ModuleRegistry, validate_registry
from fah_connection.sources import ModuleSourceLoader
from support import RECORD_SCRIPT, GitModuleFixture, registry_entry, write_module, write_registry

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

    def test_secret_values_from_env_skip_config_variables_and_short_values(self) -> None:
        from fah_connection.modules import secret_values_from_env

        registry = ModuleRegistry.load(ROOT / "modules.json")
        env = {
            # Настоящие секреты — редактируются.
            "TELEGRAM_BOT_TOKEN": "123456:real-bot-token",
            "GITHUB_TOKEN": "ghp_real_token_value_1234567890",
            "FAH_WEBHOOK_SECRET": "webhook-secret-value",
            # Конфиг в required_secrets — НЕ редактируется (иначе режет текст события).
            "FAH_HELLO_EXPORT_OUT": "/tmp/hello-export.jsonl",
            "FAH_ISSUE_REPO": "owner/repo",
            "FAH_ISSUE_SYNC_MODE": "dry-run",
            "TELEGRAM_CHAT_ID": "42",
            "FAH_WEBHOOK_URL": "https://hooks.example.com/notify?token=capability",
            # Короткое значение даже с секретным именем — не редактируется.
            "FAH_SHORT_TOKEN": "short",
        }
        values = secret_values_from_env(registry, env)
        self.assertIn("123456:real-bot-token", values)
        self.assertIn("ghp_real_token_value_1234567890", values)
        self.assertIn("webhook-secret-value", values)
        for config in (
            "/tmp/hello-export.jsonl",
            "owner/repo",
            "dry-run",
            "42",
            "https://hooks.example.com/notify?token=capability",
            "short",
        ):
            self.assertNotIn(config, values)

    def test_bus_does_not_mangle_config_values_or_received_at(self) -> None:
        # conn-audit4 P1: конфиг-переменные из required_secrets (owner/repo, 42)
        # не должны вырезаться из свободного текста события и ломать received_at.
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            registry_path = write_registry(
                base, [registry_entry("probe", manifest="modules/probe/module.yml")]
            )
            write_module(
                base,
                "probe",
                RECORD_SCRIPT,
                required_secrets=[
                    "FAH_ISSUE_REPO",
                    "TELEGRAM_CHAT_ID",
                    "FAH_TEST_SECRET",
                ],
            )
            env = {
                "FAH_ISSUE_REPO": "owner/repo",
                "TELEGRAM_CHAT_ID": "42",
                "FAH_TEST_SECRET": "real-secret-value-123",
            }
            store = EventStore(base / "events.jsonl")
            with mock.patch.dict(os.environ, env, clear=False):
                result = EventBus(store, registry_path=registry_path).publish(
                    {
                        "type": "publish_dispatched",
                        "title": "publish owner/repo",
                        "detail": "received 42 at 06:42 and real-secret-value-123",
                        "url": "https://github.com/owner/repo/issues/1",
                    }
                )
            self.assertTrue(result.append.appended)
            stored = store.read_events()[0]
            self.assertEqual(stored["title"], "publish owner/repo")
            self.assertIn("06:42", stored["detail"])
            self.assertNotIn("real-secret-value-123", json.dumps(stored))
            self.assertEqual(stored["url"], "https://github.com/owner/repo/issues/1")
            self.assertRegex(
                stored["received_at"],
                r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$",
            )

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


class ExternalModuleRegistryTest(unittest.TestCase):
    """Записи с пином ``sha``: fetched-дерево, изоляция ошибок, без fallback."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.registry_dir = self.base / "bus"
        self.registry_dir.mkdir()
        self.fixture = GitModuleFixture(self.base / "remote")
        self.sha = self.fixture.commit(
            {
                "module.yml": yaml.safe_dump(MANIFEST, sort_keys=False),
                "run.py": RECORD_SCRIPT,
            },
            "module",
        )
        self.fixture.publish()
        self.cache = self.base / "cache"
        self.loader = self.loader_for(self.fixture.remote_base)

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def loader_for(self, remote_base: str) -> ModuleSourceLoader:
        return ModuleSourceLoader(
            cache_dir=self.cache,
            remote_base=remote_base,
            env={"PATH": os.environ.get("PATH", os.defpath)},
        )

    def external_entry(self, **changes: object) -> dict[str, object]:
        entry: dict[str, object] = {
            "name": "sample",
            "repo": "test/sample",
            "manifest": "module.yml",
            "sha": self.sha,
        }
        entry.update(changes)
        return entry

    def document(self, *entries: dict[str, object]) -> dict[str, object]:
        return {"version": 1, "modules": list(entries) or [self.external_entry()]}

    def load(self, document: object, loader: ModuleSourceLoader | None = None) -> ModuleRegistry:
        return ModuleRegistry.from_dict(  # type: ignore[arg-type]
            document,  # type: ignore[arg-type]
            registry_dir=self.registry_dir,
            loader=loader or self.loader,
        )

    def test_external_entry_loads_manifest_from_fetched_tree(self) -> None:
        registry = self.load(self.document())
        self.assertEqual(registry.failures, ())
        entry = registry.entries[0]
        self.assertTrue(entry.external)
        self.assertEqual(entry.sha, self.sha)
        self.assertEqual(entry.module.name, "sample")
        self.assertIn(self.cache.resolve(), entry.module_dir.parents)
        self.assertNotIn(self.registry_dir.resolve(), entry.module_dir.parents)

    def test_external_entry_runs_entrypoint_from_fetched_tree(self) -> None:
        registry = self.load(self.document())
        results = registry.dispatch({"type": "daily_digest", "title": "e"})
        self.assertEqual([(item.module, item.status) for item in results], [("sample", "delivered")])
        entry = registry.entries[0]
        self.assertTrue((entry.module_dir / "record.jsonl").is_file())
        self.assertFalse((self.registry_dir / "record.jsonl").exists())

    def test_pin_without_loader_is_rejected(self) -> None:
        with self.assertRaises(RegistryValidationError):
            validate_registry(self.document(), registry_dir=self.registry_dir)

    def test_invalid_pin_values_are_rejected_structurally(self) -> None:
        for value in ("main", "latest", self.sha[:7], self.sha + "0", "g" * 40, 123, True, "", None):
            with self.subTest(value=value):
                with self.assertRaises(RegistryValidationError):
                    validate_registry(
                        self.document(self.external_entry(sha=value)),
                        registry_dir=self.registry_dir,
                        loader=self.loader,
                    )

    def test_unavailable_source_is_isolated_and_visible(self) -> None:
        write_module(self.registry_dir, "good", RECORD_SCRIPT)
        registry = self.load(
            self.document(
                {"name": "good", "repo": "test/good", "manifest": "modules/good/module.yml"},
                self.external_entry(repo="test/absent"),
            )
        )
        self.assertEqual([entry.name for entry in registry.entries], ["good"])
        self.assertEqual([(failure.name, failure.reason) for failure in registry.failures],
                         [("sample", "git-failed")])
        results = [(item.module, item.status) for item in registry.dispatch({"type": "daily_digest"})]
        self.assertIn(("good", "delivered"), results)
        self.assertIn(("sample", "error"), results)
        health = {(item.module, item.status) for item in registry.healthchecks()}
        self.assertIn(("sample", "unhealthy"), health)

    def test_failed_external_module_does_not_fall_back_to_local_manifest(self) -> None:
        # Локальная копия с тем же именем и путём манифеста не должна
        # подхватиться, если внешний источник не загрузился (fallback запрещён).
        marker = self.registry_dir / "fallback-marker"
        (self.registry_dir / "module.yml").write_text(
            yaml.safe_dump(MANIFEST, sort_keys=False), encoding="utf-8"
        )
        (self.registry_dir / "run.py").write_text(
            f"open({str(marker)!r}, 'w').close()\n", encoding="utf-8"
        )
        registry = self.load(self.document(self.external_entry(repo="test/absent")))
        self.assertEqual(registry.entries, ())
        self.assertEqual(len(registry.failures), 1)
        registry.dispatch({"type": "daily_digest"})
        self.assertFalse(marker.exists())

    def test_manifest_symlink_escape_is_rejected(self) -> None:
        outside = self.base / "outside-module.yml"
        outside.write_text(yaml.safe_dump(MANIFEST, sort_keys=False), encoding="utf-8")
        escape_sha = self.fixture.commit_symlink("module.yml", str(outside), "escape")
        self.fixture.publish()
        registry = self.load(self.document(self.external_entry(sha=escape_sha)))
        self.assertEqual(registry.entries, ())
        self.assertEqual(registry.failures[0].reason, "manifest-escape")

    def test_entrypoint_traversal_is_rejected(self) -> None:
        bad_sha = self.fixture.commit(
            {
                "module.yml": yaml.safe_dump(
                    dict(MANIFEST, entrypoint="../escape.py"), sort_keys=False
                ),
                "escape.py": "print('escape')\n",
            },
            "traversal",
        )
        self.fixture.publish()
        registry = self.load(self.document(self.external_entry(sha=bad_sha)))
        self.assertEqual(registry.entries, ())
        self.assertEqual(registry.failures[0].reason, "manifest-invalid")

    def test_unknown_pin_is_fail_closed(self) -> None:
        registry = self.load(self.document(self.external_entry(sha="f" * 40)))
        self.assertEqual(registry.entries, ())
        self.assertIn(registry.failures[0].reason, {"git-failed", "pin-mismatch"})

    def test_duplicate_name_is_rejected_before_fetch(self) -> None:
        with self.assertRaises(RegistryValidationError):
            self.load(self.document(self.external_entry(), self.external_entry(sha="a" * 40)))

    def test_same_manifest_in_distinct_sources_is_allowed(self) -> None:
        second = GitModuleFixture(self.base / "remote", repo="test/second", work_name="work-two")
        second_sha = second.commit(
            {
                "module.yml": yaml.safe_dump(dict(MANIFEST, name="second"), sort_keys=False),
                "run.py": RECORD_SCRIPT,
            },
            "second",
        )
        second.publish()
        registry = self.load(
            self.document(
                self.external_entry(),
                {
                    "name": "second",
                    "repo": "test/second",
                    "manifest": "module.yml",
                    "sha": second_sha,
                },
            )
        )
        self.assertEqual(registry.failures, ())
        self.assertEqual({entry.name for entry in registry.entries}, {"sample", "second"})

    def test_bus_keeps_append_and_delivers_others_when_external_fails(self) -> None:
        write_module(self.registry_dir, "good", RECORD_SCRIPT)
        registry = self.load(
            self.document(
                {"name": "good", "repo": "test/good", "manifest": "modules/good/module.yml"},
                self.external_entry(repo="test/absent"),
            )
        )
        store = EventStore(self.base / "events.jsonl")
        bus = EventBus(store, registry=registry)
        result = bus.publish({"type": "daily_digest", "title": "bus"})
        self.assertTrue(result.append.appended)
        self.assertEqual(len(store.read_events()), 1)
        statuses = {(item.module, item.status) for item in result.modules}
        self.assertIn(("good", "delivered"), statuses)
        self.assertIn(("sample", "error"), statuses)


if __name__ == "__main__":
    unittest.main()
