#!/usr/bin/env python3
"""Канонический реестр модулей FAH: строгий формат ядра и изоляция вызовов.

``modules.json`` (JSON рядом с манифестами)::

    {"version": 1,
     "modules": [{"name": "hello-export",
                  "repo": "free-autonomy-harness/fah-connection",
                  "manifest": "modules/hello-export/module.yml",
                  "enabled": true}]}

Каждая запись ссылается на ``module.yml`` внутри каталога реестра; манифест
валидируется строгим контрактом ядра (``fah_connection.manifest``), имя в
манифесте обязано совпадать с именем записи. Неизвестные ключи, дубликаты
имён/манифестов, несуществующие манифесты и выход за каталог реестра —
ошибки (fail-closed).

Одно намеренное отличие от core-валидатора: несколько модулей могут быть
вендорены в один репозиторий шины, поэтому ``repo`` не обязан быть уникальным
(уникальны ``name`` и ``manifest``). Это зафиксировано в README.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import stat
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from .errors import ManifestError, RegistryValidationError
from .executor import (
    check_health,
    redact,
    run_entrypoint,
)
from .manifest import NAME_RE, load_manifest
from .sources import ModuleSourceError, ModuleSourceLoader, normalize_pin

__all__ = [
    "HealthResult",
    "Module",
    "ModuleRegistry",
    "ModuleResult",
    "RegistryEntry",
    "RegistryFailure",
    "RegistryValidationError",
    "load_registry",
    "validate_registry",
]

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGISTRY_PATH = ROOT / "modules.json"

REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$")
# Имя файла манифеста в реестре: фиксировано контрактом, traversal запрещён.
REGISTRY_MANIFEST_RE = re.compile(
    r"^(?!.*(?:^|/)\.\.(?:/|$))(?:[A-Za-z0-9_.@+-]+/)*module\.(?:yml|yaml)$"
)
REGISTRY_KEYS = frozenset({"version", "modules"})
REGISTRY_ENTRY_KEYS = frozenset({"name", "repo", "manifest", "enabled", "sha"})
MAX_REGISTRY_BYTES = 1024 * 1024
MAX_MODULES = 64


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
class RegistryEntry:
    """Запись modules.json вместе с загруженным и провалидированным манифестом."""

    name: str
    repo: str
    manifest: str
    enabled: bool
    module: Module
    manifest_path: Path
    sha: str | None = None

    @property
    def module_dir(self) -> Path:
        return self.manifest_path.parent

    @property
    def external(self) -> bool:
        return self.sha is not None

    @property
    def effective_enabled(self) -> bool:
        """Оба переключателя (реестр и манифест) должны быть true (fail-closed)."""

        return self.enabled and self.module.enabled


@dataclass(frozen=True)
class RegistryFailure:
    """Внешний модуль, источник которого не загрузился: он НИКОГДА не исполняется.

    Ошибка изолирована на уровне записи (остальные модули доставляются), но не
    скрывается: CLI/шина печатают её, dispatch возвращает статус ``error``.
    """

    name: str
    repo: str
    sha: str
    reason: str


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


def default_registry_path() -> Path:
    return Path(os.environ.get("FAH_MODULES", str(DEFAULT_REGISTRY_PATH)))


# required_secrets в контракте ядра — это и секреты, и обязательные
# конфиг-переменные (FAH_HELLO_EXPORT_OUT, FAH_ISSUE_REPO, FAH_ISSUE_SYNC_MODE,
# TELEGRAM_CHAT_ID, FAH_WEBHOOK_URL). В redaction store попадают только
# значения с секретоподобным именем (SECRET/TOKEN/KEY/PASSWORD/...): иначе
# обычный текст события (owner/repo, 42 из received_at) вырезается как секрет.
_SECRET_VARIABLE_RE = re.compile(
    r"(?i)(?<![a-z0-9])"
    r"(?:secrets?|token|api[_-]?key|access[_-]?key|private[_-]?key|keys?|"
    r"passw(?:or)?d|credentials?|auth|bearer)"
    r"(?![a-z0-9])"
)
# Значение короче 8 символов слишком часто встречается в обычном тексте
# события (42, live, dry-run): маскировать его как секрет нельзя.
MIN_SECRET_VALUE_LENGTH = 8


def _is_secret_variable(name: str, value: str) -> bool:
    """Настоящий секрет для redaction: секретоподобное имя и длина >= 8."""

    return len(value) >= MIN_SECRET_VALUE_LENGTH and bool(_SECRET_VARIABLE_RE.search(name))


def secret_values_from_env(
    registry: "ModuleRegistry | None", env: Mapping[str, str] | None = None
) -> tuple[str, ...]:
    """Значения required_secrets всех записей реестра: для redaction в store.

    Единый источник для шины (``bus.EventBus``) и CLI durable-store: кто бы
    ни аппендил событие, секрет-паттерны вычищаются до записи в JSONL.
    Конфиг-переменные из required_secrets (не секреты) и слишком короткие
    значения отбрасываются: см. :func:`_is_secret_variable`.
    """

    if registry is None:
        return ()
    environment = os.environ if env is None else env
    values: list[str] = []
    for entry in registry.entries:
        for name in entry.module.required_secrets:
            value = environment.get(name, "")
            if value.strip() and _is_secret_variable(name, value):
                values.append(value)
    return tuple(values)


def _no_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise RegistryValidationError(f"дубликат JSON-ключа {key!r} (fail-closed)")
        result[key] = value
    return result


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RegistryValidationError(f"{field} must be a non-empty string")
    return value.strip()


def _validate_registry(
    document: Mapping[str, Any],
    *,
    registry_dir: str | Path = ".",
    loader: ModuleSourceLoader | None = None,
) -> tuple[tuple[RegistryEntry, ...], tuple[RegistryFailure, ...]]:
    """Провалидировать modules.json и загрузить все module.yml (fail-closed).

    Запись без ``sha`` — вендоренный модуль: манифест обязан лежать внутри
    каталога реестра (прежний контракт). Запись с ``sha`` (полный 40-hex commit
    SHA) — внешний модуль: источник материализуется загрузчиком строго на пине,
    манифест валидируется по fetched-дереву. Ошибка загрузки внешнего источника
    не роняет остальные записи: она возвращается как :class:`RegistryFailure`
    (без fallback на ветку/вендоренную копию).
    """
    if not isinstance(document, Mapping):
        raise RegistryValidationError("registry root must be an object")
    unknown = set(document) - REGISTRY_KEYS
    if unknown:
        raise RegistryValidationError(
            f"unknown registry fields: {', '.join(sorted(map(str, unknown)))}"
        )
    version = document.get("version", 1)
    if isinstance(version, bool) or not isinstance(version, int) or version != 1:
        raise RegistryValidationError("registry version must be the integer 1")
    raw_modules = document.get("modules")
    if not isinstance(raw_modules, list):
        raise RegistryValidationError("registry modules must be a list")
    if len(raw_modules) > MAX_MODULES:
        raise RegistryValidationError(f"registry modules must not exceed {MAX_MODULES} entries")

    base = Path(registry_dir).resolve()
    entries: list[RegistryEntry] = []
    failures: list[RegistryFailure] = []
    seen_names: set[str] = set()
    # Уникальность манифеста — в пределах его источника: вендоренные записи
    # делят каталог реестра, внешние живут в своих fetched-деревьях repo@sha.
    seen_manifests: set[tuple[str, str]] = set()
    for index, raw in enumerate(raw_modules):
        where = f"modules[{index}]"
        if not isinstance(raw, Mapping):
            raise RegistryValidationError(f"{where} must be an object")
        unknown = set(raw) - REGISTRY_ENTRY_KEYS
        if unknown:
            raise RegistryValidationError(
                f"{where}: unknown fields: {', '.join(sorted(map(str, unknown)))}"
            )
        missing = {"name", "repo"} - set(raw)
        if missing:
            raise RegistryValidationError(f"{where}: missing fields: {', '.join(sorted(missing))}")
        name = _text(raw["name"], f"{where}.name")
        if not NAME_RE.fullmatch(name):
            raise RegistryValidationError(f"{where}.name is not a DNS-style module name")
        repo = _text(raw["repo"], f"{where}.repo")
        if not REPO_RE.fullmatch(repo) or ".." in repo:
            raise RegistryValidationError(f"{where}.repo must look like owner/repo")
        manifest_rel = raw.get("manifest", "module.yml")
        if not isinstance(manifest_rel, str) or not REGISTRY_MANIFEST_RE.fullmatch(manifest_rel):
            raise RegistryValidationError(
                f"{where}.manifest must be a relative path to module.yml(yaml) "
                "inside the registry directory"
            )
        enabled = raw.get("enabled", True)
        if not isinstance(enabled, bool):
            raise RegistryValidationError(f"{where}.enabled must be a boolean")
        sha_value = raw["sha"] if "sha" in raw else None
        sha: str | None = None
        if "sha" in raw:
            try:
                sha = normalize_pin(sha_value)
            except ModuleSourceError as exc:
                raise RegistryValidationError(f"{where}.sha: {exc.reason}") from exc
        if name in seen_names:
            raise RegistryValidationError(f"duplicate module name {name!r}")
        manifest_key = ("" if sha is None else f"{repo}@{sha}", manifest_rel)
        if manifest_key in seen_manifests:
            raise RegistryValidationError(f"duplicate module manifest {manifest_rel!r}")
        seen_names.add(name)
        seen_manifests.add(manifest_key)

        if sha is not None:
            if loader is None:
                raise RegistryValidationError(
                    f"{where}: external module pin (sha) requires a source loader "
                    "(fail-closed)"
                )
            try:
                source = loader.materialize(repo, sha)
            except ModuleSourceError as exc:
                failures.append(RegistryFailure(name, repo, sha, exc.reason))
                continue
            root = source.directory.resolve()
            manifest_path = (root / manifest_rel).resolve()
            if root not in manifest_path.parents:
                failures.append(RegistryFailure(name, repo, sha, "manifest-escape"))
                continue
            if not manifest_path.is_file():
                failures.append(RegistryFailure(name, repo, sha, "manifest-missing"))
                continue
            try:
                manifest_document = load_manifest(manifest_path)
            except ManifestError:
                failures.append(RegistryFailure(name, repo, sha, "manifest-invalid"))
                continue
            module = _module_from_manifest(manifest_document)
            if module.name != name:
                failures.append(RegistryFailure(name, repo, sha, "manifest-name-mismatch"))
                continue
            entries.append(
                RegistryEntry(
                    name=name,
                    repo=repo,
                    manifest=manifest_rel,
                    enabled=enabled,
                    module=module,
                    manifest_path=manifest_path,
                    sha=sha,
                )
            )
            continue

        manifest_path = (base / manifest_rel).resolve()
        if base not in manifest_path.parents:
            raise RegistryValidationError(
                f"{where}.manifest escapes the registry directory (fail-closed)"
            )
        if not manifest_path.is_file():
            raise RegistryValidationError(f"{where}.manifest not found: {manifest_path}")
        try:
            manifest_document = load_manifest(manifest_path)
        except ManifestError as exc:
            raise RegistryValidationError(f"{where}: {exc}") from exc
        module = _module_from_manifest(manifest_document)
        if module.name != name:
            raise RegistryValidationError(
                f"{where}: manifest name {module.name!r} does not match registry name {name!r}"
            )
        entries.append(
            RegistryEntry(
                name=name,
                repo=repo,
                manifest=manifest_rel,
                enabled=enabled,
                module=module,
                manifest_path=manifest_path,
            )
        )
    return tuple(entries), tuple(failures)


def validate_registry(
    document: Mapping[str, Any],
    *,
    registry_dir: str | Path = ".",
    loader: ModuleSourceLoader | None = None,
) -> tuple[RegistryEntry, ...]:
    """Строгая валидация: любая ошибка источника поднимается как исключение.

    Для загрузки шины с изоляцией ошибок внешних модулей используется
    :meth:`ModuleRegistry.from_dict` (он сохраняет их как ``failures``).
    """
    entries, failures = _validate_registry(
        document, registry_dir=registry_dir, loader=loader
    )
    if failures:
        first = failures[0]
        raise RegistryValidationError(
            f"module {first.name!r} failed to load ({first.reason})"
        )
    return entries


class ModuleRegistry:
    def __init__(
        self,
        entries: Sequence[RegistryEntry],
        failures: Sequence[RegistryFailure] = (),
    ) -> None:
        self.entries = tuple(entries)
        self.failures = tuple(failures)

    @property
    def modules(self) -> tuple[Module, ...]:
        return tuple(entry.module for entry in self.entries)

    @classmethod
    def from_dict(
        cls,
        document: Mapping[str, Any],
        *,
        registry_dir: str | Path = ".",
        loader: ModuleSourceLoader | None = None,
    ) -> "ModuleRegistry":
        entries, failures = _validate_registry(
            document, registry_dir=registry_dir, loader=loader
        )
        return cls(entries, failures)

    @staticmethod
    def _read_registry(path: Path) -> bytes:
        """Прочитать modules.json с лимитом ДО чтения и без блокировки на FIFO."""

        try:
            fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
        except OSError as exc:
            raise RegistryValidationError(f"{path}: cannot read registry: {exc}") from exc
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise RegistryValidationError(
                    f"{path}: registry is not a regular file (fail-closed)"
                )
            with os.fdopen(fd, "rb") as handle:
                fd = -1
                raw = handle.read(MAX_REGISTRY_BYTES + 1)
        except OSError as exc:
            raise RegistryValidationError(f"{path}: cannot read registry: {exc}") from exc
        finally:
            if fd >= 0:
                os.close(fd)
        if len(raw) > MAX_REGISTRY_BYTES:
            raise RegistryValidationError(
                f"{path}: registry larger than {MAX_REGISTRY_BYTES} bytes (fail-closed)"
            )
        return raw

    @classmethod
    def load(
        cls,
        path: str | os.PathLike[str] | None = None,
        *,
        loader: ModuleSourceLoader | None = None,
    ) -> "ModuleRegistry":
        registry_path = Path(path) if path is not None else default_registry_path()
        raw = cls._read_registry(registry_path)
        try:
            document = json.loads(raw.decode("utf-8"), object_pairs_hook=_no_duplicate_json_keys)
        except UnicodeDecodeError as exc:
            raise RegistryValidationError(f"{registry_path}: registry is not UTF-8") from exc
        except json.JSONDecodeError as exc:
            raise RegistryValidationError(
                f"{registry_path}: invalid registry JSON at line {exc.lineno}, column {exc.colno}"
            ) from exc
        except RegistryValidationError:
            # Дубликат ключа от object_pairs_hook (_no_duplicate_json_keys):
            # RegistryValidationError — подкласс ValueError, поэтому его надо
            # пробросить раньше общего except ValueError, сохранив сообщение.
            raise
        except RecursionError as exc:
            # Глубокая вложенность JSON: сырой RecursionError не должен давать
            # traceback вместо RegistryValidationError (fail-closed, как bus).
            raise RegistryValidationError(
                f"{registry_path}: registry JSON is nested too deeply"
            ) from exc
        except ValueError as exc:
            # int-литерал > 4300 цифр кидает сырой ValueError мимо JSONDecodeError.
            raise RegistryValidationError(
                f"{registry_path}: invalid registry JSON ({exc.__class__.__name__})"
            ) from exc
        # Штатная среда шины: источник внешних модулей из env (кэш вне дерева).
        effective_loader = loader if loader is not None else ModuleSourceLoader()
        return cls.from_dict(
            document,
            registry_dir=registry_path.resolve().parent,
            loader=effective_loader,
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
        return tuple(
            parent_env[name]
            for name in module.required_secrets
            if parent_env.get(name, "").strip()
        )

    @staticmethod
    def _missing_secrets(module: Module, parent_env: Mapping[str, str]) -> tuple[str, ...]:
        return tuple(name for name in module.required_secrets if not parent_env.get(name, "").strip())

    def check_health(
        self,
        entry: RegistryEntry,
        *,
        parent_env: Mapping[str, str] | None = None,
    ) -> HealthResult:
        if not entry.effective_enabled:
            return HealthResult(entry.name, "disabled")
        healthy = check_health(entry.module, entry.module_dir, parent_env=parent_env)
        return HealthResult(entry.name, "healthy" if healthy else "unhealthy")

    def healthchecks(self, *, parent_env: Mapping[str, str] | None = None) -> list[HealthResult]:
        results = [self.check_health(entry, parent_env=parent_env) for entry in self.entries]
        # Не загрузившийся внешний источник не «здоров» и не скрывается.
        results.extend(HealthResult(failure.name, "unhealthy") for failure in self.failures)
        return results

    def dispatch(
        self,
        event: Mapping[str, Any],
        *,
        parent_env: Mapping[str, str] | None = None,
        delivered: Iterable[str] = (),
    ) -> list[ModuleResult]:
        """Вызвать подписчиков изолированно; ошибка одного не прерывает остальных.

        ``delivered`` — модули, которым это событие уже успешно доставлено в
        прошлый раз (delivery-ledger шины): они не запускаются повторно, а в
        результате восстанавливается их прежний успешный статус.
        """
        source = os.environ if parent_env is None else parent_env
        already_delivered = frozenset(delivered)
        results: list[ModuleResult] = []
        for entry in self.entries:
            module = entry.module
            if not self._subscribes(module, event):
                continue
            try:
                results.append(
                    self._dispatch_one(
                        entry,
                        event,
                        source=source,
                        already_delivered=already_delivered,
                    )
                )
            except (Exception, SystemExit):
                # Изоляция: сбой в обработке одного модуля не прерывает
                # доставку остальным и не поднимается в шину.
                results.append(ModuleResult(module.name, "error"))
        # Не загрузившийся внешний модуль виден в результате, но не исполняется
        # и не подменяется вендоренной копией (fail-closed, без fallback).
        results.extend(ModuleResult(failure.name, "error") for failure in self.failures)
        return results

    def _dispatch_one(
        self,
        entry: RegistryEntry,
        event: Mapping[str, Any],
        *,
        source: Mapping[str, str],
        already_delivered: frozenset[str],
    ) -> ModuleResult:
        module = entry.module
        if module.name in already_delivered:
            return ModuleResult(module.name, "delivered")
        if not entry.effective_enabled:
            return ModuleResult(module.name, "disabled")
        if self._missing_secrets(module, source):
            return ModuleResult(module.name, "missing-secrets")
        if not check_health(module, entry.module_dir, parent_env=source):
            return ModuleResult(module.name, "unhealthy")
        run = run_entrypoint(module, entry.module_dir, event, parent_env=source)
        secrets = self._secret_values(module, source)
        if run.stdout:
            print(redact(run.stdout, secrets), end="" if run.stdout.endswith("\n") else "\n")
        if run.stderr:
            print(
                redact(run.stderr, secrets),
                end="" if run.stderr.endswith("\n") else "\n",
                file=sys.stderr,
            )
        return ModuleResult(module.name, run.status)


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
    for failure in registry.failures:
        print(
            f"{failure.name}: failed to load external module "
            f"({failure.repo}@{failure.sha[:12]}, {failure.reason})",
            file=sys.stderr,
        )
    if not args.health:
        if registry.failures:
            print(
                f"registry degraded: {len(registry.entries)} modules, "
                f"{len(registry.failures)} failed"
            )
            return 1
        print(f"registry ok: {len(registry.entries)} modules")
        return 0
    unhealthy = bool(registry.failures)
    for result in registry.healthchecks():
        print(f"{result.module}: {result.status}")
        unhealthy = unhealthy or result.status == "unhealthy"
    return 1 if unhealthy else 0


if __name__ == "__main__":
    raise SystemExit(main())
