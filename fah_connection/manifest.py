#!/usr/bin/env python3
"""Парсер плоского module.yml без внешней YAML-зависимости."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from .modules import Module, RegistryValidationError, validate_module


def _scalar(value: str) -> Any:
    value = value.strip()
    if value == "[]":
        return []
    if value == "true":
        return True
    if value == "false":
        return False
    if value.startswith('"'):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError as exc:
            raise RegistryValidationError("invalid quoted scalar in module.yml") from exc
        if not isinstance(parsed, str):
            raise RegistryValidationError("module.yml scalar must be a string")
        return parsed
    if value.startswith("'") and value.endswith("'") and len(value) >= 2:
        return value[1:-1].replace("''", "'")
    if not value or value[0] in "[{":
        raise RegistryValidationError("unsupported scalar in module.yml; use a string or block list")
    return value


def parse_manifest(text: str) -> Module:
    """Разбирает только безопасный плоский YAML-контракт, не произвольный YAML."""

    document: dict[str, Any] = {}
    active_list: str | None = None
    for line_number, original in enumerate(text.splitlines(), 1):
        if not original.strip() or original.lstrip().startswith("#"):
            continue
        stripped = original.strip()
        indented = original[:1].isspace()
        if indented:
            if active_list is None or not stripped.startswith("-") or stripped == "-":
                raise RegistryValidationError(f"invalid module.yml list item at line {line_number}")
            document[active_list].append(_scalar(stripped[1:]))
            continue
        active_list = None
        key, separator, value = stripped.partition(":")
        if not separator or not key or key in document:
            raise RegistryValidationError(f"invalid module.yml entry at line {line_number}")
        if value.strip():
            document[key] = _scalar(value)
        else:
            document[key] = []
            active_list = key
    return validate_module(document)


def load_manifest(path: str | Path = "module.yml") -> Module:
    return parse_manifest(Path(path).read_text(encoding="utf-8"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate a FAH leaf module.yml")
    parser.add_argument("manifest", nargs="?", default="module.yml")
    parser.add_argument("--json", action="store_true", help="print the registry entry, without secret values")
    args = parser.parse_args(argv)
    try:
        module = load_manifest(args.manifest)
    except (OSError, RegistryValidationError) as exc:
        parser.exit(2, f"module manifest invalid: {exc}\n")
    if args.json:
        print(json.dumps(module.as_dict(), ensure_ascii=False, indent=2))
    else:
        print(f"module manifest ok: {module.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
