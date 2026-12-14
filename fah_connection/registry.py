#!/usr/bin/env python3
"""Реестр модулей FAH v2: строгий разбор ``modules.json`` (fail-closed).

Канонический формат v2::

    {"version": 2,
     "modules": [{"name": "hello-export",
                  "repo": "free-autonomy-harness/fah-connection",
                  "manifest": "modules/hello-export/module.yml",
                  "sha": "0123456789abcdef0123456789abcdef01234567",
                  "enabled": true}]}

Запись описывает ИСТОЧНИК модуля: ``repo`` (owner/name), путь ``manifest``
внутри репозитория (``module.yml``/``module.yaml``, без traversal) и
необязательный ``sha`` — 40-hex коммит, к которому модуль пинован. ``sha`` из
одних нулей запрещён; без ``sha`` запись не пинована.

Legacy v1 (локальный манифест рядом с реестром) читается для совместимости::

    {"version": 1, "modules": [{name, repo, manifest, enabled}]}

v1 устарел (``DeprecationWarning``), в нём нет ``sha``; миграция:
``python3 -m fah_connection.migrate``. Inline-формат (поля манифеста внутри
записи реестра) больше не поддерживается: ``parse_registry`` подсказывает
мигратор.

Здесь нет загрузки манифестов и исполнения модулей: это зона
``fah_connection.modules`` (а загрузка ``repo@sha`` из кэша — фаза C,
``loader.py``).
"""
from __future__ import annotations

import json
import os
import re
import warnings
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Mapping

from .errors import RegistryValidationError
from .manifest import NAME_RE

__all__ = [
    "CURRENT_REGISTRY_VERSION",
    "DEFAULT_REGISTRY_PATH",
    "INLINE_MANIFEST_KEYS",
    "MAX_MODULES",
    "MIGRATOR_HINT",
    "REGISTRY_MANIFEST_RE",
    "REPO_RE",
    "RegistryEntry",
    "RegistryValidationError",
    "SHA_RE",
    "ZERO_SHA",
    "default_registry_path",
    "load_registry",
    "parse_registry",
    "validate_manifest_path",
    "validate_repo",
    "validate_sha",
]

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGISTRY_PATH = ROOT / "modules.json"
CURRENT_REGISTRY_VERSION = 2

REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$")
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
ZERO_SHA = "0" * 40
# Путь манифеста в репозитории модуля: только module.yml|yaml, без '.', '..',
# абсолютных путей и обратных слэшей.
REGISTRY_MANIFEST_RE = re.compile(
    r"^(?!.*(?:^|/)\.\.?/)(?:[A-Za-z0-9_.@+-]+/)*module\.(?:yml|yaml)$"
)

REGISTRY_KEYS = frozenset({"version", "modules"})
V1_ENTRY_KEYS = frozenset({"name", "repo", "manifest", "enabled"})
V2_ENTRY_KEYS = frozenset({"name", "repo", "manifest", "sha", "enabled"})
# Поля inline-формата (манифест прямо в записи реестра до выделения module.yml).
INLINE_MANIFEST_KEYS = frozenset(
    {"kind", "entrypoint", "subscribe", "publish", "required_secrets", "healthcheck"}
)
MAX_REGISTRY_BYTES = 1024 * 1024
MAX_MODULES = 64
MIGRATOR_HINT = "python3 -m fah_connection.migrate"


@dataclass(frozen=True)
class RegistryEntry:
    """Запись реестра: источник модуля (repo/manifest) и опциональный pin sha.

    ``version`` — версия документа реестра, из которого пришла запись (1 или 2).
    """

    name: str
    repo: str
    manifest: str = "module.yml"
    sha: str | None = None
    enabled: bool = True
    version: int = 2

    @property
    def pinned(self) -> bool:
        return self.sha is not None

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "name": self.name,
            "repo": self.repo,
            "manifest": self.manifest,
        }
        if self.sha is not None:
            data["sha"] = self.sha
        data["enabled"] = self.enabled
        return data


def default_registry_path() -> Path:
    return Path(os.environ.get("FAH_MODULES", str(DEFAULT_REGISTRY_PATH)))


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RegistryValidationError(f"{field} must be a non-empty string")
    return value.strip()


def validate_repo(value: Any, *, where: str = "repo") -> str:
    """owner/name: два сегмента GitHub-репозитория, без traversal."""
    if not isinstance(value, str):
        raise RegistryValidationError(f"{where} must be an owner/name string")
    repo = value.strip()
    if not REPO_RE.fullmatch(repo) or ".." in repo:
        raise RegistryValidationError(f"{where} must look like owner/name: {value!r}")
    return repo


def validate_sha(value: Any, *, where: str = "sha") -> str:
    """40-hex git sha, канонический lowercase; all-zero запрещён."""
    if not isinstance(value, str):
        raise RegistryValidationError(f"{where} must be a 40-hex string")
    sha = value.lower()
    if not SHA_RE.fullmatch(sha):
        raise RegistryValidationError(f"{where} must be 40 hex characters: {value!r}")
    if sha == ZERO_SHA:
        raise RegistryValidationError(f"{where} must not be the all-zero sha (fail-closed)")
    return sha


def validate_manifest_path(value: Any, *, where: str = "manifest") -> str:
    """Относительный путь к module.yml|yaml внутри репозитория, без traversal."""
    if not isinstance(value, str) or not value:
        raise RegistryValidationError(f"{where} must be a non-empty relative path")
    if "\\" in value or "\x00" in value:
        raise RegistryValidationError(f"{where} must be a posix path without NUL: {value!r}")
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in (".", "..") for part in path.parts):
        raise RegistryValidationError(f"{where} traversal/absolute path запрещён: {value!r}")
    if not REGISTRY_MANIFEST_RE.fullmatch(value):
        raise RegistryValidationError(
            f"{where} must be a relative path to module.yml(yaml) inside the module repo: {value!r}"
        )
    return value


def _no_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise RegistryValidationError(f"дубликат JSON-ключа {key!r} (fail-closed)")
        result[key] = value
    return result


def _parse_entry(
    raw: Mapping[str, Any], *, index: int, version: int, where: str
) -> RegistryEntry:
    where_i = f"{where}: modules[{index}]"
    inline = sorted(set(raw) & INLINE_MANIFEST_KEYS)
    if inline:
        raise RegistryValidationError(
            f"{where_i}: inline-манифест ({', '.join(inline)}) в реестре устарел; "
            f"выполните миграцию: {MIGRATOR_HINT} --registry {where}"
        )
    allowed = V2_ENTRY_KEYS if version == 2 else V1_ENTRY_KEYS
    unknown = set(raw) - allowed
    if unknown:
        if "sha" in unknown:
            raise RegistryValidationError(
                f"{where_i}: sha допустим только в реестре version 2 "
                "(в v1 миграция: python3 -m fah_connection.migrate)"
            )
        raise RegistryValidationError(
            f"{where_i}: unknown fields: {', '.join(sorted(map(str, unknown)))}"
        )
    missing = {"name", "repo"} - set(raw)
    if missing:
        raise RegistryValidationError(f"{where_i}: missing fields: {', '.join(sorted(missing))}")
    name = _text(raw["name"], f"{where_i}.name")
    if not NAME_RE.fullmatch(name):
        raise RegistryValidationError(f"{where_i}.name is not a DNS-style module name")
    repo = validate_repo(raw["repo"], where=f"{where_i}.repo")
    manifest = validate_manifest_path(
        raw.get("manifest", "module.yml"), where=f"{where_i}.manifest"
    )
    enabled = raw.get("enabled", True)
    if not isinstance(enabled, bool):
        raise RegistryValidationError(f"{where_i}.enabled must be a boolean")
    sha = None
    if version == 2 and "sha" in raw:
        sha = validate_sha(raw["sha"], where=f"{where_i}.sha")
    return RegistryEntry(
        name=name,
        repo=repo,
        manifest=manifest,
        sha=sha,
        enabled=enabled,
        version=version,
    )


def parse_registry(
    document: Mapping[str, Any], *, where: str = "modules.json"
) -> tuple[RegistryEntry, ...]:
    """Провалидировать документ реестра (v2 канонический, v1 legacy) и вернуть записи."""
    if not isinstance(document, Mapping):
        raise RegistryValidationError(f"{where}: registry root must be an object")
    unknown = set(document) - REGISTRY_KEYS
    if unknown:
        raise RegistryValidationError(
            f"{where}: unknown registry fields: {', '.join(sorted(map(str, unknown)))}"
        )
    if "version" not in document:
        raise RegistryValidationError(f"{where}: registry version is required (1 or 2)")
    version = document["version"]
    if isinstance(version, bool) or not isinstance(version, int):
        raise RegistryValidationError(f"{where}: registry version must be the integer 1 or 2")
    if version not in (1, 2):
        raise RegistryValidationError(
            f"{where}: unsupported registry version {version!r} (допустимо 1 или 2)"
        )
    raw_modules = document.get("modules")
    if not isinstance(raw_modules, list):
        raise RegistryValidationError(f"{where}: registry modules must be a list")
    if len(raw_modules) > MAX_MODULES:
        raise RegistryValidationError(
            f"{where}: registry modules must not exceed {MAX_MODULES} entries"
        )
    entries: list[RegistryEntry] = []
    seen_names: set[str] = set()
    seen_sources: set[tuple[str, str]] = set()
    for index, raw in enumerate(raw_modules):
        if not isinstance(raw, Mapping):
            raise RegistryValidationError(f"{where}: modules[{index}] must be an object")
        entry = _parse_entry(raw, index=index, version=version, where=where)
        if entry.name in seen_names:
            raise RegistryValidationError(f"{where}: duplicate module name {entry.name!r}")
        source = (entry.repo, entry.manifest)
        if source in seen_sources:
            raise RegistryValidationError(
                f"{where}: duplicate module source {entry.repo}/{entry.manifest}"
            )
        seen_names.add(entry.name)
        seen_sources.add(source)
        entries.append(entry)
    if version == 1:
        warnings.warn(
            f"{where}: реестр version 1 устарел (локальный манифест, без sha); "
            f"миграция: {MIGRATOR_HINT} --registry {where}",
            DeprecationWarning,
            stacklevel=3,
        )
    return tuple(entries)


def load_registry(path: str | os.PathLike[str] | None = None) -> tuple[RegistryEntry, ...]:
    """Прочитать и провалидировать ``modules.json`` (fail-closed)."""
    registry_path = Path(path) if path is not None else default_registry_path()
    try:
        raw = registry_path.read_bytes()
    except OSError as exc:
        raise RegistryValidationError(f"{registry_path}: cannot read registry: {exc}") from exc
    if len(raw) > MAX_REGISTRY_BYTES:
        raise RegistryValidationError(
            f"{registry_path}: registry larger than {MAX_REGISTRY_BYTES} bytes (fail-closed)"
        )
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RegistryValidationError(f"{registry_path}: registry is not UTF-8") from exc
    try:
        document = json.loads(text, object_pairs_hook=_no_duplicate_json_keys)
    except json.JSONDecodeError as exc:
        raise RegistryValidationError(
            f"{registry_path}: invalid registry JSON at line {exc.lineno}, column {exc.colno}"
        ) from exc
    return parse_registry(document, where=str(registry_path))
