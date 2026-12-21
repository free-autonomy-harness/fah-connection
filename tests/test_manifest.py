"""Строгий контракт module.yml (как scripts/module_manifest.py ядра)."""
from __future__ import annotations

import errno
import os
import tempfile
import threading
import tracemalloc
import unittest
from pathlib import Path
from unittest import mock

import yaml

from fah_connection.errors import ManifestError
from fah_connection.manifest import load_manifest, parse_manifest

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "modules" / "hello-export" / "module.yml"


def manifest_dict(**changes: object) -> dict[str, object]:
    document: dict[str, object] = {
        "name": "sample",
        "kind": "workflow",
        "entrypoint": "run.py",
        "enabled": True,
        "subscribe": ["daily_digest"],
        "publish": [],
        "required_secrets": [],
        "healthcheck": {"type": "command", "argv": ["python3", "run.py", "--healthcheck"]},
    }
    document.update(changes)
    return document


class RepositoryManifestsTest(unittest.TestCase):
    def test_all_repository_manifests_are_valid(self) -> None:
        expected = {
            "module.yml": "console",
            "connectors/telegram/module.yml": "telegram",
            "modules/hello-export/module.yml": "hello-export",
            "modules/webhook-notify/module.yml": "webhook-notify",
        }
        for relative, name in expected.items():
            with self.subTest(manifest=relative):
                document = load_manifest(ROOT / relative)
                self.assertEqual(document["name"], name)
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

    def test_hello_export_manifest_is_enabled_and_declares_export_env(self) -> None:
        document = load_manifest(MANIFEST)
        self.assertTrue(document["enabled"])
        self.assertEqual(document["required_secrets"], ["FAH_HELLO_EXPORT_OUT"])
        self.assertEqual(document["entrypoint"], "hello_export/events.py")
        self.assertEqual(document["healthcheck"]["type"], "command")


class ManifestStrictnessTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tempdir.name)
        (self.root / "run.py").write_text("print('ok')\n", encoding="utf-8")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def parse(self, document: object):
        return parse_manifest(yaml.safe_dump(document), module_dir=self.root)

    def test_valid_document_is_normalized(self) -> None:
        document = self.parse(manifest_dict())
        self.assertEqual(document["subscribe"], ["daily_digest"])
        self.assertEqual(document["healthcheck"], {
            "type": "command",
            "argv": ["python3", "run.py", "--healthcheck"],
        })

    def test_unknown_and_missing_keys_are_rejected(self) -> None:
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(extra="x"))
        document = manifest_dict()
        del document["healthcheck"]
        with self.assertRaises(ManifestError):
            self.parse(document)

    def test_name_kind_and_enabled_are_strict(self) -> None:
        for name in ("Sample", "-lead", "a", ""):
            with self.subTest(name=name), self.assertRaises(ManifestError):
                self.parse(manifest_dict(name=name))
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(kind="other"))
        # Строка "true" вместо bool запрещена.
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(enabled="true"))

    def test_entrypoint_must_be_a_safe_existing_file(self) -> None:
        for value in ("/abs/run.py", "./run.py", "../run.py", "missing.py", "a\\b.py"):
            with self.subTest(entrypoint=value), self.assertRaises(ManifestError):
                self.parse(manifest_dict(entrypoint=value))

    def test_subscribe_and_publish_patterns(self) -> None:
        self.parse(manifest_dict(subscribe=["telegram.*", "issue.opened"]))
        for value in ("*", "a**b", "Issue.Opened"):
            with self.subTest(subscribe=value), self.assertRaises(ManifestError):
                self.parse(manifest_dict(subscribe=[value]))
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(publish=["issue.*"]))
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(subscribe=["a", "a"]))

    def test_required_secrets_are_names_only(self) -> None:
        self.parse(manifest_dict(required_secrets=["TOKEN", "FAH_HELLO_EXPORT_OUT"]))
        for value in ("TOKEN=value", "lowercase", "TOKEN:VALUE"):
            with self.subTest(secrets=value), self.assertRaises(ManifestError):
                self.parse(manifest_dict(required_secrets=[value]))

    def test_healthcheck_forms(self) -> None:
        self.parse(manifest_dict(healthcheck="python3 run.py"))
        self.parse(manifest_dict(healthcheck={"type": "command", "command": "python3 run.py"}))
        self.parse(manifest_dict(healthcheck={
            "type": "http", "url": "https://example.com/health", "expect_status": 204,
            "timeout_seconds": 2,
        }))
        self.parse(manifest_dict(healthcheck={
            "type": "tcp", "host": "127.0.0.1", "port": 8080,
        }))

    def test_healthcheck_rejects_interpolation_and_secrets(self) -> None:
        for command in ("python3 $HOME/run.py", "python3 `id`", "run\nrm -rf /"):
            with self.subTest(command=command), self.assertRaises(ManifestError):
                self.parse(manifest_dict(healthcheck=command))
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(
                required_secrets=["FAH_TEST_SECRET"],
                healthcheck="check $FAH_TEST_SECRET",
            ))
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(healthcheck={
                "type": "http", "url": "https://user:pass@example.com/health",
            }))
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(healthcheck={"type": "unknown"}))

    def test_secret_values_are_rejected(self) -> None:
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(required_secrets=["TOKEN=value"]))
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(extra_field="ghp_" + "A1b2C3d4E5" * 4))

    def test_duplicate_yaml_keys_are_rejected(self) -> None:
        text = "name: sample\nname: other\n"
        with self.assertRaises(ManifestError):
            parse_manifest(text, module_dir=self.root)

    def test_yaml_aliases_are_rejected(self) -> None:
        # Anchor+alias раскрывается при загрузке: даже 256 КБ файла могут
        # раздуться экспоненциально, поэтому alias запрещён целиком.
        text = (
            "name: sample\n"
            "kind: workflow\n"
            "entrypoint: run.py\n"
            "healthcheck: &hc {type: command, argv: [python3, run.py]}\n"
            "subscribe: *hc\n"
        )
        with self.assertRaises(ManifestError) as caught:
            parse_manifest(text, module_dir=self.root)
        self.assertIn("alias", str(caught.exception))

    def test_argv_healthcheck_must_not_reference_secret_names(self) -> None:
        with self.assertRaises(ManifestError):
            self.parse(manifest_dict(
                required_secrets=["FAH_TEST_SECRET"],
                healthcheck={
                    "type": "command",
                    "argv": ["python3", "run.py", "FAH_TEST_SECRET"],
                },
            ))
        # Обычный argv без имён секретов валиден.
        self.parse(manifest_dict(
            required_secrets=["FAH_TEST_SECRET"],
            healthcheck={
                "type": "command",
                "argv": ["python3", "run.py", "--healthcheck"],
            },
        ))

    def test_huge_manifest_is_rejected_without_buffering_it(self) -> None:
        # 256 КБ лимит должен действовать ДО чтения: sparse-файл 64 МБ не
        # должен оказаться в памяти целиком (иначе adversarial module.yml
        # на гигабайты убивает процесс по OOM вместо ManifestError).
        big = self.root / "huge.yml"
        with big.open("wb") as handle:
            handle.truncate(64 * 1024 * 1024)
        tracemalloc.start()
        try:
            with self.assertRaises(ManifestError) as caught:
                load_manifest(big)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertIn("слишком большой", str(caught.exception))
        self.assertLess(peak, 8 * 1024 * 1024)

    @unittest.skipUnless(hasattr(os, "mkfifo"), "mkfifo is POSIX-only")
    def test_fifo_manifest_is_rejected_without_blocking(self) -> None:
        # read_bytes() на FIFO висит навсегда; валидатор обязан отказать.
        fifo = self.root / "module.yml"
        os.mkfifo(fifo)
        outcome: list[BaseException] = []

        def read() -> None:
            try:
                load_manifest(fifo)
            except BaseException as exc:  # noqa: BLE001 - фиксируем любой исход
                outcome.append(exc)

        thread = threading.Thread(target=read, daemon=True)
        thread.start()
        thread.join(5)
        self.assertFalse(thread.is_alive(), "load_manifest blocked on a FIFO")
        self.assertEqual(len(outcome), 1)
        self.assertIsInstance(outcome[0], ManifestError)

    def test_directory_manifest_is_rejected_as_non_regular(self) -> None:
        # S_ISREG-гейт: каталог не должен читаться как файл (сырой OSError).
        directory = self.root / "module.yml"
        directory.mkdir()
        with self.assertRaises(ManifestError) as caught:
            load_manifest(directory)
        self.assertIn("не обычный файл", str(caught.exception))

    @unittest.skipUnless(os.path.exists("/dev/zero"), "/dev/zero is POSIX-only")
    def test_device_manifest_is_rejected_as_non_regular(self) -> None:
        # /dev/zero бесконечен: без S_ISREG он выглядел бы просто «большим файлом».
        with self.assertRaises(ManifestError) as caught:
            load_manifest("/dev/zero")
        self.assertIn("не обычный файл", str(caught.exception))

    def test_read_error_is_wrapped_in_manifest_error(self) -> None:
        class EioHandle:
            def __init__(self, fd: int, mode: str) -> None:
                self._fd = fd

            def __enter__(self) -> "EioHandle":
                return self

            def __exit__(self, *exc: object) -> None:
                os.close(self._fd)

            def read(self, size: int) -> bytes:
                raise OSError(errno.EIO, "input/output error")

        path = self.root / "module.yml"
        path.write_text("name: sample\n", encoding="utf-8")
        with mock.patch("fah_connection.manifest.os.fdopen", EioHandle):
            with self.assertRaises(ManifestError) as caught:
                load_manifest(path)
        self.assertIn("не читается", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
