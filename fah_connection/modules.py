#!/usr/bin/env python3
"""Канонический реестр модулей FAH: разбор ``modules.json`` и изоляция вызовов.

Документ реестра валидируется ``fah_connection.registry``::

    {"version": 2,
     "modules": [{"name": "hello-export",
                  "repo": "free-autonomy-harness/fah-connection",
                  "manifest": "modules/hello-export/module.yml",
                  "sha": "<40 hex | отсутствует>",
                  "enabled": true}]}

Запись реестра описывает источник модуля (repo + manifest + опциональный
sha). Манифест загружается загрузчиком (``loader``): в фазе B это локальный
``LocalLoader`` (каталог реестра, без сети); ``prepare(loader)`` мемоизирует
результат, поэтому каждый модуль грузится один раз. ``dispatch`` и
``healthchecks`` принимают loader и готовят записи сами.

Одно намеренное отличие от core-валидатора: несколько модулей могут быть
вендорены в один репозиторий шины, поэтому ``repo`` не обязан быть
уникальным (уникальны ``name`` и пара ``(repo, manifest)``). Это
зафиксировано в README.
"""
from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from .errors import ManifestError, RegistryValidationError
from .executor import (
    check_health,
    redact,
    run_entrypoint,
)
from .manifest import load_manifest
from .registry import (
    RegistryEntry,
    default_registry_path,
    load_registry as load_registry_document,
    parse_registry,
)

__all__ = [
    "HealthResult",
    "LocalLoader",
    "Loader",
    "Module",
    "ModuleRegistry",
    "ModuleResult",
    "PreparedModule",
    "RegistryEntry",
    "RegistryValidationError",
    "default_registry_path",
    "load_registry",
    "validate_registry",
]


@dataclass(frozen=True)
class Module:
    """Нормализованный module.yml (поля контракта ядра)."""

    name: str
    kind: str
    entrypoint: str
    enabled: bool
    subscribe: tuple[str, ...]
    publish: tuple[str, ...]
    required_secrets: tuple[str, ...]
    healthcheck: Mapping[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "entrypoint": self.entrypoint,
            "enabled": self.enabled,
            "subscribe": list(self.subscribe),
            "publish": list(self.publish),
            "required_secrets": list(self.required_secrets),
            "healthcheck": dict(self.healthcheck),
        }


def _module_from_manifest(document: Mapping[str, Any]) -> Module:
    return Module(
        name=str(document["name"]),
        kind=str(document["kind"]),
        entrypoint=str(document["entrypoint"]),
        enabled=bool(document["enabled"]),
        subscribe=tuple(document["subscribe"]),
        publish=tuple(document["publish"]),
        required_secrets=tuple(document["required_secrets"]),
        healthcheck=dict(document["healthcheck"]),
    )


@dataclass(frozen=True)
class PreparedModule:
    """Запись реестра + загруженный и провалидированный манифест."""

    entry: RegistryEntry
    module: Module
    manifest_path: Path
    source: str

    @property
    def name(self) -> str:
        return self.entry.name

    @property
    def repo(self) -> str:
        return self.entry.repo

    @property
    def manifest(self) -> str:
        return self.entry.manifest

    @property
    def sha(self) -> str | None:
        return self.entry.sha

    @property
    def enabled(self) -> bool:
        return self.entry.enabled

    @property
    def version(self) -> int:
        return self.entry.version

    @property
    def module_dir(self) -> Path:
        return self.manifest_path.parent

    @property
    def effective_enabled(self) -> bool:
        """Оба переключателя (реестр и манифест) должны быть true (fail-closed)."""

        return self.entry.enabled and self.module.enabled


# Загрузчик записи реестра: возвращает подготовленный модуль или падает
# RegistryValidationError. Фаза C (loader.py) добавит загрузку repo@sha из кэша.
Loader = Callable[[RegistryEntry], PreparedModule]


@dataclass
class LocalLoader:
    """Локальный загрузчик: манифест из каталога реестра, без сети.

    ``offline`` фиксирует намерение не ходить в сеть; в фазе B сеть и так не
    используется, флаг станет значимым в фазе C (loader.py, repo@sha).
    """

    registry_dir: Path
    offline: bool = False

    def __post_init__(self) -> None:
        self.registry_dir = Path(self.registry_dir).resolve()

    def __call__(self, entry: RegistryEntry) -> PreparedModule:
        base = self.registry_dir
        manifest_path = (base / entry.manifest).resolve()
        if base not in manifest_path.parents:
            raise RegistryValidationError(
                f"модуль {entry.name!r}: manifest {entry.manifest!r} выходит за каталог "
                "реестра (fail-closed)"
            )
        if not manifest_path.is_file():
            mode = "offline" if self.offline else "local"
            raise RegistryValidationError(
                f"модуль {entry.name!r}: манифест не найден: {manifest_path} "
                f"({mode}; загрузка repo@sha из кэша — фаза C loader.py)"
            )
        try:
            document = load_manifest(manifest_path)
        except ManifestError as exc:
            raise RegistryValidationError(f"модуль {entry.name!r}: {exc}") from exc
        module = _module_from_manifest(document)
        if module.name != entry.name:
            raise RegistryValidationError(
                f"модуль {entry.name!r}: имя в манифесте {module.name!r} не совпадает"
            )
        return PreparedModule(
            entry=entry,
            module=module,
            manifest_path=manifest_path,
            source=str(manifest_path),
        )


@dataclass(frozen=True)
class HealthResult:
    module: str
    status: str  # healthy | unhealthy | disabled

    @property
    def healthy(self) -> bool:
        return self.status == "healthy"


@dataclass(frozen=True)
class ModuleResult:
    module: str
    status: str  # delivered | skipped | disabled | missing-secrets | unhealthy | timeout | error


class ModuleRegistry:
    def __init__(
        self,
        entries: Sequence[RegistryEntry],
        *,
        registry_path: str | os.PathLike[str] | None = None,
        registry_dir: str | os.PathLike[str] | None = None,
    ) -> None:
        self.entries = tuple(entries)
        self.registry_path = (
            Path(registry_path).resolve() if registry_path is not None else None
        )
        if registry_dir is not None:
            self.registry_dir = Path(registry_dir).resolve()
        elif self.registry_path is not None:
            self.registry_dir = self.registry_path.parent
        else:
            self.registry_dir = Path.cwd()
        # memo: имя модуля -> подготовленный манифест (каждый грузится один раз).
        self._prepared: dict[str, PreparedModule] = {}

    @property
    def modules(self) -> tuple[Module, ...]:
        return tuple(item.module for item in self.prepare())

    @classmethod
    def from_dict(
        cls,
        document: Mapping[str, Any],
        *,
        registry_dir: str | os.PathLike[str] = ".",
    ) -> "ModuleRegistry":
        return cls(parse_registry(document), registry_dir=registry_dir)

    @classmethod
    def load(cls, path: str | os.PathLike[str] | None = None) -> "ModuleRegistry":
        registry_path = Path(path) if path is not None else default_registry_path()
        return cls(load_registry_document(registry_path), registry_path=registry_path)

    def local_loader(self, *, offline: bool = False) -> LocalLoader:
        return LocalLoader(self.registry_dir, offline=offline)

    def prepare(self, loader: Loader | None = None) -> tuple[PreparedModule, ...]:
        """Загрузить манифесты всех записей (memo: повторный вызов не перечитывает)."""
        if loader is None:
            loader = self.local_loader()
        for entry in self.entries:
            if entry.name not in self._prepared:
                self._prepared[entry.name] = loader(entry)
        return tuple(self._prepared[entry.name] for entry in self.entries)

    @property
    def prepared(self) -> tuple[PreparedModule, ...]:
        """Уже подготовленные модули в порядке реестра (без загрузки новых)."""
        return tuple(
            self._prepared[entry.name]
            for entry in self.entries
            if entry.name in self._prepared
        )

    def require_sha(self) -> None:
        """Fail-closed: у каждого включённого модуля должен быть sha-pin."""
        missing = [entry.name for entry in self.entries if entry.enabled and entry.sha is None]
        if missing:
            raise RegistryValidationError(
                "--require-sha: у включённых модулей нет sha: " + ", ".join(missing)
            )

    @staticmethod
    def _subscribes(module: Module, event: Mapping[str, Any]) -> bool:
        event_type = event.get("type")
        if not isinstance(event_type, str):
            return False
        for pattern in module.subscribe:
            if pattern == event_type:
                return True
            if pattern.endswith(".*") and event_type.startswith(pattern[:-1]):
                return True
        return False

    @staticmethod
    def _secret_values(module: Module, parent_env: Mapping[str, str]) -> tuple[str, ...]:
        return tuple(parent_env[name] for name in module.required_secrets if parent_env.get(name))

    @staticmethod
    def _missing_secrets(module: Module, parent_env: Mapping[str, str]) -> tuple[str, ...]:
        return tuple(name for name in module.required_secrets if not parent_env.get(name, "").strip())

    def check_health(
        self,
        item: PreparedModule,
        *,
        parent_env: Mapping[str, str] | None = None,
    ) -> HealthResult:
        if not item.effective_enabled:
            return HealthResult(item.name, "disabled")
        healthy = check_health(item.module, item.module_dir, parent_env=parent_env)
        return HealthResult(item.name, "healthy" if healthy else "unhealthy")

    def healthchecks(
        self,
        *,
        loader: Loader | None = None,
        parent_env: Mapping[str, str] | None = None,
    ) -> list[HealthResult]:
        return [
            self.check_health(item, parent_env=parent_env) for item in self.prepare(loader)
        ]

    def dispatch(
        self,
        event: Mapping[str, Any],
        *,
        loader: Loader | None = None,
        parent_env: Mapping[str, str] | None = None,
    ) -> list[ModuleResult]:
        """Вызвать подписчиков изолированно; ошибка одного не прерывает остальных."""
        source = os.environ if parent_env is None else parent_env
        results: list[ModuleResult] = []
        for item in self.prepare(loader):
            module = item.module
            if not self._subscribes(module, event):
                continue
            if not item.effective_enabled:
                results.append(ModuleResult(module.name, "disabled"))
                continue
            if self._missing_secrets(module, source):
                results.append(ModuleResult(module.name, "missing-secrets"))
                continue
            if not check_health(module, item.module_dir, parent_env=source):
                results.append(ModuleResult(module.name, "unhealthy"))
                continue
            run = run_entrypoint(module, item.module_dir, event, parent_env=source)
            secrets = self._secret_values(module, source)
            if run.stdout:
                print(redact(run.stdout, secrets), end="" if run.stdout.endswith("\n") else "\n")
            if run.stderr:
                print(
                    redact(run.stderr, secrets),
                    end="" if run.stderr.endswith("\n") else "\n",
                    file=sys.stderr,
                )
            results.append(ModuleResult(module.name, run.status))
        return results


def validate_registry(
    document: Mapping[str, Any],
    *,
    registry_dir: str | os.PathLike[str] = ".",
) -> tuple[PreparedModule, ...]:
    """Совместимость: провалидировать документ и локально загрузить манифесты."""
    return ModuleRegistry.from_dict(document, registry_dir=registry_dir).prepare()


def load_registry(path: str | os.PathLike[str] | None = None) -> ModuleRegistry:
    return ModuleRegistry.load(path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate modules.json, prepare manifests and run module health-checks"
    )
    parser.add_argument("--registry", default=str(default_registry_path()))
    parser.add_argument("--health", action="store_true")
    parser.add_argument(
        "--prepare", action="store_true", help="загрузить манифесты и показать sha/source"
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="не выходить в сеть (в фазе B загрузчик и так локальный)",
    )
    parser.add_argument(
        "--require-sha",
        action="store_true",
        help="ошибка, если у включённого модуля нет sha-pin",
    )
    args = parser.parse_args(argv)
    try:
        registry = ModuleRegistry.load(args.registry)
        if args.require_sha:
            registry.require_sha()
    except (OSError, RegistryValidationError) as exc:
        print(f"registry invalid: {exc}", file=sys.stderr)
        return 2
    loader = registry.local_loader(offline=args.offline)
    if args.prepare:
        try:
            for item in registry.prepare(loader):
                print(
                    f"{item.name}: version={item.version} "
                    f"sha={item.sha or '-'} source={item.source}"
                )
        except RegistryValidationError as exc:
            print(f"registry invalid: {exc}", file=sys.stderr)
            return 2
        if not args.health:
            return 0
    if not args.health:
        pinned = sum(1 for entry in registry.entries if entry.pinned)
        print(f"registry ok: {len(registry.entries)} modules ({pinned} pinned)")
        return 0
    unhealthy = False
    try:
        results = registry.healthchecks(loader=loader)
    except RegistryValidationError as exc:
        print(f"registry invalid: {exc}", file=sys.stderr)
        return 2
    for result in results:
        print(f"{result.module}: {result.status}")
        unhealthy = unhealthy or result.status == "unhealthy"
    return 1 if unhealthy else 0


if __name__ == "__main__":
    raise SystemExit(main())
