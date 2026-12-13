"""Схема реестра, module.yml, health-check и изоляция ошибок."""
from __future__ import annotations

import json
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

from fah_connection.manifest import load_manifest, parse_manifest
from fah_connection.modules import (
    FIELDS,
    ModuleRegistry,
    RegistryValidationError,
    validate_module,
    validate_registry,
)

ROOT = Path(__file__).resolve().parents[1]
EVENT = {"type": "daily_digest", "title": "daily", "source": "test"}


def entry(name: str, **changes: object) -> dict[str, object]:
    raw: dict[str, object] = {
        "name": name,
        "kind": "connector",
        "entrypoint": f"fake_{name.replace('-', '_')}:consume",
        "subscribe": ["*"],
        "publish": [],
        "required_secrets": [],
        "healthcheck": f"fake_{name.replace('-', '_')}:healthcheck",
        "enabled": True,
    }
    raw.update(changes)
    return raw


def register(name: str, *, consume: object, healthcheck: object = lambda: True) -> None:
    fake = types.ModuleType(f"fake_{name.replace('-', '_')}")
    fake.consume = consume  # type: ignore[attr-defined]
    fake.healthcheck = healthcheck  # type: ignore[attr-defined]
    sys.modules[fake.__name__] = fake


class RegistrySchemaTest(unittest.TestCase):
    def test_repository_registry_is_valid_and_contains_secret_names_only(self) -> None:
        document = json.loads((ROOT / "modules.json").read_text(encoding="utf-8"))
        modules = validate_registry(document)
        self.assertEqual({module.name for module in modules}, {"console", "telegram"})
        telegram = next(module for module in modules if module.name == "telegram")
        self.assertEqual(
            set(telegram.required_secrets),
            {"TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"},
        )
        for module in modules:
            for secret_name in module.required_secrets:
                self.assertNotIn("=", secret_name)
                self.assertNotIn(":", secret_name)
                self.assertRegex(secret_name, r"^[A-Z][A-Z0-9_]*$")

    def test_required_fields_and_allowed_kinds_are_enforced(self) -> None:
        for field in FIELDS:
            raw = entry("sample")
            del raw[field]
            with self.subTest(missing=field), self.assertRaises(RegistryValidationError):
                validate_module(raw)
        for kind in ("connector", "ui", "workflow"):
            self.assertEqual(validate_module(entry("sample", kind=kind)).kind, kind)
        with self.assertRaises(RegistryValidationError):
            validate_module(entry("sample", kind="other"))

    def test_secret_values_and_non_boolean_enabled_are_rejected(self) -> None:
        for secrets in (["TOKEN=value"], ["lowercase"], ["TOKEN:VALUE"], "TOKEN"):
            with self.subTest(secrets=secrets), self.assertRaises(RegistryValidationError):
                validate_module(entry("sample", required_secrets=secrets))
        with self.assertRaises(RegistryValidationError):
            validate_module(entry("sample", enabled=1))
        with self.assertRaises(RegistryValidationError):
            validate_module(entry("sample", secret_value="not-allowed"))

    def test_duplicate_names_are_rejected(self) -> None:
        with self.assertRaises(RegistryValidationError):
            validate_registry({"version": 1, "modules": [entry("same"), entry("same")]})


class ManifestTest(unittest.TestCase):
    def test_repository_template_is_a_valid_registry_entry(self) -> None:
        module = load_manifest(ROOT / "module.yml")
        self.assertEqual(module.name, "hello-export")
        self.assertEqual(module.kind, "workflow")
        self.assertFalse(module.enabled)
        self.assertEqual(set(module.as_dict()), FIELDS)

    def test_manifest_rejects_secret_assignment(self) -> None:
        text = (ROOT / "module.yml").read_text(encoding="utf-8").replace(
            "required_secrets: []", "required_secrets: TOKEN=value"
        )
        with self.assertRaises(RegistryValidationError):
            parse_manifest(text)


class ModuleIsolationTest(unittest.TestCase):
    def tearDown(self) -> None:
        for name in list(sys.modules):
            if name.startswith("fake_"):
                del sys.modules[name]

    def test_healthcheck_failure_does_not_block_next_module(self) -> None:
        calls: list[dict[str, object]] = []

        def broken_health() -> None:
            raise RuntimeError("secret-containing error must not be logged")

        register("broken", consume=lambda event: None, healthcheck=broken_health)
        register("working", consume=calls.append)
        registry = ModuleRegistry.from_dict(
            {"version": 1, "modules": [entry("broken"), entry("working")]}
        )
        results = registry.dispatch(EVENT)
        self.assertEqual([(item.module, item.status) for item in results], [
            ("broken", "unhealthy"),
            ("working", "delivered"),
        ])
        self.assertEqual(calls, [EVENT])

    def test_handler_exception_and_system_exit_are_isolated(self) -> None:
        calls: list[dict[str, object]] = []

        def crash(event: dict[str, object]) -> None:
            raise RuntimeError("down")

        def exit_module(event: dict[str, object]) -> None:
            raise SystemExit(3)

        register("crash", consume=crash)
        register("exit", consume=exit_module)
        register("working", consume=calls.append)
        registry = ModuleRegistry.from_dict(
            {"version": 1, "modules": [entry("crash"), entry("exit"), entry("working")]}
        )
        results = registry.dispatch(EVENT)
        self.assertEqual([item.status for item in results], ["error", "error", "delivered"])
        self.assertEqual(calls, [EVENT])

    def test_disabled_module_is_not_called(self) -> None:
        consume = mock.Mock()
        health = mock.Mock(return_value=True)
        register("disabled", consume=consume, healthcheck=health)
        registry = ModuleRegistry.from_dict(
            {"version": 1, "modules": [entry("disabled", enabled=False)]}
        )
        results = registry.dispatch(EVENT)
        self.assertEqual(results[0].status, "disabled")
        consume.assert_not_called()
        health.assert_not_called()

    def test_missing_secret_and_unavailable_module_do_not_escape(self) -> None:
        consume = mock.Mock()
        register("secret", consume=consume)
        registry = ModuleRegistry.from_dict(
            {
                "version": 1,
                "modules": [
                    entry("secret", required_secrets=["FAH_TEST_MISSING_SECRET"]),
                    entry("absent", entrypoint="module_that_does_not_exist:consume"),
                ],
            }
        )
        with mock.patch.dict("os.environ", {}, clear=True):
            results = registry.dispatch(EVENT)
        self.assertEqual([item.status for item in results], ["missing-secrets", "unhealthy"])
        consume.assert_not_called()


if __name__ == "__main__":
    unittest.main()
