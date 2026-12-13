#!/usr/bin/env python3
"""Реестр модулей, health-check и fail-soft вызов обработчиков."""
from __future__ import annotations

import argparse
import importlib
import json
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGISTRY_PATH = ROOT / "modules.json"
KINDS = frozenset({"connector", "ui", "workflow"})
FIELDS = frozenset(
    {
        "name",
        "kind",
        "entrypoint",
        "subscribe",
        "publish",
        "required_secrets",
        "healthcheck",
        "enabled",
    }
)
NAME_RE = re.compile(r"^[a-z][a-z0-9-]*$")
ENTRYPOINT_RE = re.compile(
    r"^(?:[A-Za-z_][A-Za-z0-9_]*\.)*[A-Za-z_][A-Za-z0-9_]*:[A-Za-z_][A-Za-z0-9_]*$"
)
SECRET_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")


class RegistryValidationError(ValueError):
    """modules.json или module.yml не соответствует контракту."""


@dataclass(frozen=True)
class Module:
    name: str
    kind: str
    entrypoint: str
    subscribe: tuple[str, ...]
    publish: tuple[str, ...]
    required_secrets: tuple[str, ...]
    healthcheck: str
    enabled: bool

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "entrypoint": self.entrypoint,
            "subscribe": list(self.subscribe),
            "publish": list(self.publish),
            "required_secrets": list(self.required_secrets),
            "healthcheck": self.healthcheck,
            "enabled": self.enabled,
        }


@dataclass(frozen=True)
class HealthResult:
    module: str
    status: str

    @property
    def healthy(self) -> bool:
        return self.status == "healthy"


@dataclass(frozen=True)
class ModuleResult:
    module: str
    status: str


def default_registry_path() -> Path:
    return Path(os.environ.get("FAH_MODULES", str(DEFAULT_REGISTRY_PATH)))


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RegistryValidationError(f"{field} must be a non-empty string")
    return value.strip()


def _string_list(value: Any, field: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise RegistryValidationError(f"{field} must be a list")
    result = tuple(_text(item, f"{field} item") for item in value)
    if len(set(result)) != len(result):
        raise RegistryValidationError(f"{field} must not contain duplicates")
    return result


def validate_module(raw: Mapping[str, Any]) -> Module:
    if not isinstance(raw, Mapping):
        raise RegistryValidationError("module entry must be an object")
    unknown = set(raw) - FIELDS
    missing = FIELDS - set(raw)
    if unknown:
        raise RegistryValidationError(f"unknown module fields: {', '.join(sorted(map(str, unknown)))}")
    if missing:
        raise RegistryValidationError(f"missing module fields: {', '.join(sorted(missing))}")

    name = _text(raw["name"], "name")
    if not NAME_RE.fullmatch(name):
        raise RegistryValidationError("name must be a lowercase DNS-style module name")
    kind = _text(raw["kind"], f"{name}.kind")
    if kind not in KINDS:
        raise RegistryValidationError(f"{name}.kind must be connector, ui or workflow")
    entrypoint = _text(raw["entrypoint"], f"{name}.entrypoint")
    healthcheck = _text(raw["healthcheck"], f"{name}.healthcheck")
    for field, value in (("entrypoint", entrypoint), ("healthcheck", healthcheck)):
        if not ENTRYPOINT_RE.fullmatch(value):
            raise RegistryValidationError(f"{name}.{field} must use package.module:function")

    subscribe = _string_list(raw["subscribe"], f"{name}.subscribe")
    publish = _string_list(raw["publish"], f"{name}.publish")
    required_secrets = _string_list(raw["required_secrets"], f"{name}.required_secrets")
    for secret_name in required_secrets:
        if not SECRET_NAME_RE.fullmatch(secret_name):
            raise RegistryValidationError(
                f"{name}.required_secrets must contain uppercase environment variable names only"
            )
    enabled = raw["enabled"]
    if not isinstance(enabled, bool):
        raise RegistryValidationError(f"{name}.enabled must be a boolean")
    return Module(
        name=name,
        kind=kind,
        entrypoint=entrypoint,
        subscribe=subscribe,
        publish=publish,
        required_secrets=required_secrets,
        healthcheck=healthcheck,
        enabled=enabled,
    )


def validate_registry(document: Mapping[str, Any]) -> tuple[Module, ...]:
    if not isinstance(document, Mapping):
        raise RegistryValidationError("registry root must be an object")
    if set(document) - {"version", "modules"}:
        raise RegistryValidationError("registry root allows only version and modules")
    if document.get("version", 1) != 1:
        raise RegistryValidationError("registry version must be 1")
    raw_modules = document.get("modules")
    if not isinstance(raw_modules, list):
        raise RegistryValidationError("registry modules must be a list")
    modules = tuple(validate_module(raw) for raw in raw_modules)
    names = [module.name for module in modules]
    if len(set(names)) != len(names):
        raise RegistryValidationError("module names must be unique")
    return modules


class ModuleRegistry:
    def __init__(self, modules: Sequence[Module]) -> None:
        self.modules = tuple(modules)

    @classmethod
    def from_dict(cls, document: Mapping[str, Any]) -> "ModuleRegistry":
        return cls(validate_registry(document))

    @classmethod
    def load(cls, path: str | os.PathLike[str] | None = None) -> "ModuleRegistry":
        registry_path = Path(path) if path is not None else default_registry_path()
        try:
            with registry_path.open("r", encoding="utf-8") as handle:
                document = json.load(handle)
        except json.JSONDecodeError as exc:
            raise RegistryValidationError(
                f"invalid registry JSON at line {exc.lineno}, column {exc.colno}"
            ) from exc
        return cls.from_dict(document)

    @staticmethod
    def _load_callable(specification: str) -> Any:
        module_name, function_name = specification.split(":", 1)
        target = getattr(importlib.import_module(module_name), function_name)
        if not callable(target):
            raise TypeError("registered target is not callable")
        return target

    def check_health(self, module: Module) -> HealthResult:
        if not module.enabled:
            return HealthResult(module.name, "disabled")
        try:
            check = self._load_callable(module.healthcheck)
            result = check()
        except (Exception, SystemExit):
            # Текст исключения может содержать конфигурацию или секрет: не логируем его.
            return HealthResult(module.name, "unhealthy")
        return HealthResult(module.name, "healthy" if result is not False else "unhealthy")

    def healthchecks(self) -> list[HealthResult]:
        return [self.check_health(module) for module in self.modules]

    @staticmethod
    def _subscribes(module: Module, event: Mapping[str, Any]) -> bool:
        event_type = event.get("type")
        return "*" in module.subscribe or event_type in module.subscribe

    @staticmethod
    def _missing_secrets(module: Module) -> tuple[str, ...]:
        return tuple(name for name in module.required_secrets if not os.environ.get(name, "").strip())

    def dispatch(self, event: Mapping[str, Any]) -> list[ModuleResult]:
        """Вызывает подписчиков независимо; ошибка одного не прерывает остальных."""

        results: list[ModuleResult] = []
        for module in self.modules:
            if not self._subscribes(module, event):
                continue
            if not module.enabled:
                results.append(ModuleResult(module.name, "disabled"))
                continue
            if self._missing_secrets(module):
                results.append(ModuleResult(module.name, "missing-secrets"))
                continue
            health = self.check_health(module)
            if not health.healthy:
                results.append(ModuleResult(module.name, "unhealthy"))
                continue
            try:
                handler = self._load_callable(module.entrypoint)
                # Копия не позволяет обработчику изменить event для следующего модуля.
                outcome = handler(dict(event))
                results.append(ModuleResult(module.name, "skipped" if outcome is False else "delivered"))
            except (Exception, SystemExit):
                results.append(ModuleResult(module.name, "error"))
        return results


def load_registry(path: str | os.PathLike[str] | None = None) -> ModuleRegistry:
    return ModuleRegistry.load(path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate modules.json and run module health-checks")
    parser.add_argument("--registry", default=str(default_registry_path()))
    parser.add_argument("--health", action="store_true")
    args = parser.parse_args(argv)
    try:
        registry = ModuleRegistry.load(args.registry)
    except (OSError, RegistryValidationError) as exc:
        print(f"registry invalid: {exc}", file=sys.stderr)
        return 2
    if not args.health:
        print(f"registry ok: {len(registry.modules)} modules")
        return 0
    unhealthy = False
    for result in registry.healthchecks():
        print(f"{result.module}: {result.status}")
        unhealthy = unhealthy or result.status == "unhealthy"
    return 1 if unhealthy else 0


if __name__ == "__main__":
    raise SystemExit(main())
