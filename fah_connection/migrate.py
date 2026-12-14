#!/usr/bin/env python3
"""Миграция реестров модулей FAH к каноническому формату v2.

Поддерживаются три входных формата (``detect_format``):

* ``inline``  — старый реестр, где поля манифеста лежали прямо в записи
  (``kind``, ``entrypoint``, ``subscribe``, ``healthcheck``…), без ``repo``;
* ``core-v1`` — ``{"version": 1, "modules": [{name, repo, manifest, enabled}]}``
  с локальным манифестом рядом с реестром;
* ``v2``      — канонический ``{"version": 2, "modules": [...]}`` с
  опциональным ``sha``.

``migrate_document`` переводит документ в v2 и возвращает предупреждения:

* inline → v2: обязателен ``--repo-map`` (``{name: owner/repo}``), иначе
  неизвестно, из какого репозитория модуль;
* без ``--sha-map`` (``{name: 40hex}``) записи остаются без pin: warning, а с
  ``--strict`` — ошибка;
* v2 идемпотентен: документ возвращается без изменений;
* дубли ``name`` и невалидные записи — ошибка.

CLI: ``python3 -m fah_connection.migrate --registry modules.json`` (вывод в
stdout) или ``--out modules.json --force`` (атомарная замена через
``os.replace``); ``--dry-run`` ничего не пишет.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import sys
import tempfile
import warnings
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Callable, Mapping

if __package__ in (None, ""):
    # Прямой запуск файлом: корень репозитория нужен для package-import.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fah_connection.errors import ManifestError, RegistryValidationError
from fah_connection.manifest import NAME_RE, load_manifest
from fah_connection.registry import (
    INLINE_MANIFEST_KEYS,
    RegistryEntry,
    parse_registry,
    validate_manifest_path,
    validate_repo,
    validate_sha,
)

__all__ = [
    "FORMAT_CORE_V1",
    "FORMAT_INLINE",
    "FORMAT_V2",
    "Migration",
    "detect_format",
    "migrate_document",
    "migrate_registry",
    "write_atomic",
]

FORMAT_INLINE = "inline"
FORMAT_CORE_V1 = "core-v1"
FORMAT_V2 = "v2"

_ENTRY_KEYS = frozenset({"name", "repo", "manifest", "sha", "enabled"})
_MAP_VALIDATORS: dict[str, Callable[..., str]] = {
    "repo-map": validate_repo,
    "sha-map": validate_sha,
}


@dataclass(frozen=True)
class Migration:
    """Результат миграции документа реестра."""

    source_format: str
    document: dict[str, Any]
    warnings: tuple[str, ...]
    changed: bool


def _no_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise RegistryValidationError(f"дубликат JSON-ключа {key!r} (fail-closed)")
        result[key] = value
    return result


def _read_json(path: Path) -> Any:
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise RegistryValidationError(f"{path}: cannot read: {exc}") from exc
    try:
        return json.loads(text, object_pairs_hook=_no_duplicate_keys)
    except json.JSONDecodeError as exc:
        raise RegistryValidationError(
            f"{path}: invalid JSON at line {exc.lineno}, column {exc.colno}"
        ) from exc


def _normalize_map(
    value: Mapping[str, str] | None,
    label: str,
    validator: Callable[..., str],
) -> dict[str, str] | None:
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise RegistryValidationError(f"{label} must be an object {{name: value}}")
    result: dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not NAME_RE.fullmatch(key):
            raise RegistryValidationError(f"{label}: недопустимое имя модуля {key!r}")
        result[key] = validator(item, where=f"{label}[{key!r}]")
    return result


def detect_format(document: Mapping[str, Any]) -> str:
    """Определить формат реестра: ``inline``, ``core-v1`` или ``v2``."""
    if not isinstance(document, Mapping):
        raise RegistryValidationError("registry root must be an object")
    version = document.get("version")
    if isinstance(version, bool) or not isinstance(version, int):
        raise RegistryValidationError("registry version must be the integer 1 or 2")
    if version == 2:
        return FORMAT_V2
    if version != 1:
        raise RegistryValidationError(f"unsupported registry version {version!r}")
    modules = document.get("modules")
    if isinstance(modules, list):
        for raw in modules:
            if isinstance(raw, Mapping) and set(raw) & INLINE_MANIFEST_KEYS:
                return FORMAT_INLINE
    return FORMAT_CORE_V1


def _document(entries: list[RegistryEntry]) -> dict[str, Any]:
    return {"version": 2, "modules": [entry.as_dict() for entry in entries]}


def _sha_warnings(
    entries: list[RegistryEntry], sha_map: Mapping[str, str] | None
) -> list[str]:
    if sha_map is None:
        if entries:
            return ["без sha-map: записи мигрируют без sha (не пинованы)"]
        return []
    missing = [entry.name for entry in entries if entry.sha is None]
    if missing:
        return [f"sha-map не покрывает модули: {', '.join(missing)} (останутся без sha)"]
    return []


def _finish(
    source_format: str,
    entries: list[RegistryEntry],
    warnings: list[str],
    *,
    strict: bool,
    where: str,
) -> Migration:
    unpinned = [entry.name for entry in entries if entry.sha is None]
    if strict and unpinned:
        raise RegistryValidationError(
            f"{where}: строгий режим: модули без sha: {', '.join(unpinned)}; передайте --sha-map"
        )
    document = _document(entries)
    # Выход обязан быть валидным v2-реестром (уникальные name и (repo, manifest)).
    parse_registry(document, where=f"{where} (после миграции)")
    return Migration(source_format, document, tuple(warnings), True)


def _migrate_inline(
    document: Mapping[str, Any],
    *,
    repo_map: Mapping[str, str] | None,
    sha_map: Mapping[str, str] | None,
    strict: bool,
    where: str,
) -> Migration:
    unknown = set(document) - {"version", "modules"}
    if unknown:
        raise RegistryValidationError(
            f"{where}: unknown registry fields: {', '.join(sorted(map(str, unknown)))}"
        )
    raw_modules = document.get("modules")
    if not isinstance(raw_modules, list):
        raise RegistryValidationError(f"{where}: registry modules must be a list")
    entries: list[RegistryEntry] = []
    seen: set[str] = set()
    for index, raw in enumerate(raw_modules):
        item_where = f"{where}: modules[{index}]"
        if not isinstance(raw, Mapping):
            raise RegistryValidationError(f"{item_where} must be an object")
        allowed = _ENTRY_KEYS | INLINE_MANIFEST_KEYS
        unknown = set(raw) - allowed
        if unknown:
            raise RegistryValidationError(
                f"{item_where}: unknown fields: {', '.join(sorted(map(str, unknown)))}"
            )
        name = raw.get("name")
        if not isinstance(name, str) or not NAME_RE.fullmatch(name):
            raise RegistryValidationError(f"{item_where}: name is required (DNS-style)")
        if name in seen:
            raise RegistryValidationError(f"{item_where}: duplicate module name {name!r}")
        seen.add(name)
        if "sha" in raw:
            raise RegistryValidationError(
                f"{item_where}: inline-запись не может содержать sha; используйте --sha-map"
            )
        repo = raw.get("repo")
        if repo is None and repo_map is not None:
            repo = repo_map.get(name)
        if repo is None:
            raise RegistryValidationError(
                f"{item_where} ({name!r}): inline-запись без repo — обязателен --repo-map"
            )
        repo = validate_repo(repo, where=f"{item_where}.repo")
        manifest = validate_manifest_path(
            raw.get("manifest", "module.yml"), where=f"{item_where}.manifest"
        )
        enabled = raw.get("enabled", True)
        if not isinstance(enabled, bool):
            raise RegistryValidationError(f"{item_where}.enabled must be a boolean")
        sha = sha_map.get(name) if sha_map is not None else None
        entries.append(
            RegistryEntry(
                name=name,
                repo=repo,
                manifest=manifest,
                sha=sha,
                enabled=enabled,
                version=2,
            )
        )
    warnings: list[str] = []
    if raw_modules:
        warnings.append(
            "inline-манифесты заменены ссылкой repo+manifest: источник истины — "
            "module.yml в репозитории модуля"
        )
    warnings.extend(_sha_warnings(entries, sha_map))
    return _finish(FORMAT_INLINE, entries, warnings, strict=strict, where=where)


def _check_local_manifests(
    entries: list[RegistryEntry], registry_dir: str | os.PathLike[str], where: str
) -> None:
    """core-v1 ссылается на локальные манифесты: битый/отсутствующий — ошибка."""
    base = Path(registry_dir).resolve()
    for entry in entries:
        manifest_path = (base / entry.manifest).resolve()
        if base not in manifest_path.parents:
            raise RegistryValidationError(
                f"{where}: модуль {entry.name!r}: manifest выходит за каталог реестра"
            )
        if not manifest_path.is_file():
            raise RegistryValidationError(
                f"{where}: модуль {entry.name!r}: манифест не найден: {manifest_path}"
            )
        try:
            load_manifest(manifest_path)
        except ManifestError as exc:
            raise RegistryValidationError(
                f"{where}: модуль {entry.name!r}: битый манифест {entry.manifest!r}: {exc}"
            ) from exc


def _migrate_core_v1(
    document: Mapping[str, Any],
    *,
    sha_map: Mapping[str, str] | None,
    strict: bool,
    registry_dir: str | os.PathLike[str] | None,
    where: str,
) -> Migration:
    with warnings.catch_warnings():
        # v1-предупреждение здесь не нужно: мы и есть мигратор.
        warnings.simplefilter("ignore", DeprecationWarning)
        entries_v1 = parse_registry(document, where=where)
    if registry_dir is not None:
        _check_local_manifests(entries_v1, registry_dir, where)
    entries = [
        replace(entry, sha=sha_map.get(entry.name) if sha_map is not None else None, version=2)
        for entry in entries_v1
    ]
    messages = _sha_warnings(entries, sha_map)
    return _finish(FORMAT_CORE_V1, entries, messages, strict=strict, where=where)


def migrate_document(
    document: Mapping[str, Any],
    *,
    repo_map: Mapping[str, str] | None = None,
    sha_map: Mapping[str, str] | None = None,
    strict: bool = False,
    registry_dir: str | os.PathLike[str] | None = None,
    where: str = "modules.json",
) -> Migration:
    """Перевести документ реестра в v2 (v2 возвращается идемпотентно)."""
    source_format = detect_format(document)
    repo_map = _normalize_map(repo_map, "repo-map", validate_repo)
    sha_map = _normalize_map(sha_map, "sha-map", validate_sha)
    if source_format == FORMAT_V2:
        parse_registry(document, where=where)
        return Migration(source_format, copy.deepcopy(dict(document)), (), False)
    if source_format == FORMAT_INLINE:
        return _migrate_inline(
            document,
            repo_map=repo_map,
            sha_map=sha_map,
            strict=strict,
            where=where,
        )
    return _migrate_core_v1(
        document,
        sha_map=sha_map,
        strict=strict,
        registry_dir=registry_dir,
        where=where,
    )


def migrate_registry(
    path: str | os.PathLike[str],
    *,
    repo_map: Mapping[str, str] | None = None,
    sha_map: Mapping[str, str] | None = None,
    strict: bool = False,
) -> Migration:
    """Прочитать реестр с диска и мигрировать (локальные манифесты проверяются)."""
    registry_path = Path(path)
    document = _read_json(registry_path)
    return migrate_document(
        document,
        repo_map=repo_map,
        sha_map=sha_map,
        strict=strict,
        registry_dir=registry_path.resolve().parent,
        where=str(registry_path),
    )


def write_atomic(path: str | os.PathLike[str], text: str) -> None:
    """Атомарно заменить файл: temp в том же каталоге + os.replace."""
    target = Path(path)
    directory = target.parent if str(target.parent) else Path(".")
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=str(directory)
    )
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Migrate modules.json to the canonical registry v2"
    )
    parser.add_argument("--registry", default="modules.json", help="входной реестр")
    parser.add_argument("--repo-map", help="JSON {name: owner/repo} для inline-записей")
    parser.add_argument("--sha-map", help="JSON {name: 40hex sha} для пиннинга")
    parser.add_argument("--strict", action="store_true", help="warning превращается в ошибку")
    parser.add_argument("--dry-run", action="store_true", help="ничего не писать")
    parser.add_argument("--force", action="store_true", help="перезаписать существующий --out")
    parser.add_argument("--out", help="куда писать (атомарно); по умолчанию stdout")
    args = parser.parse_args(argv)
    try:
        repo_map = _read_json(Path(args.repo_map)) if args.repo_map else None
        sha_map = _read_json(Path(args.sha_map)) if args.sha_map else None
        migration = migrate_registry(
            args.registry,
            repo_map=repo_map,
            sha_map=sha_map,
            strict=args.strict,
        )
    except RegistryValidationError as exc:
        print(f"migrate: {exc}", file=sys.stderr)
        return 2
    for warning in migration.warnings:
        print(f"migrate: warning: {warning}", file=sys.stderr)
    text = json.dumps(migration.document, ensure_ascii=False, indent=2) + "\n"
    if args.out is None or args.dry_run:
        print(text, end="")
        if args.dry_run and args.out:
            print(f"migrate: dry-run, {args.out} не изменён", file=sys.stderr)
        return 0
    out = Path(args.out)
    if out.exists() and not args.force:
        print(f"migrate: {out} существует; используйте --force", file=sys.stderr)
        return 2
    try:
        write_atomic(out, text)
    except OSError as exc:
        print(f"migrate: cannot write {out}: {exc}", file=sys.stderr)
        return 2
    print(
        f"migrate: {len(migration.document['modules'])} модулей записано в {out} "
        f"({migration.source_format} -> v2)",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
