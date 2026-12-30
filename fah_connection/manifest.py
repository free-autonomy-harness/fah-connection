#!/usr/bin/env python3
"""Строгая валидация ``module.yml`` по контракту ядра (P8.1, fail-closed).

Формат повторяет ``scripts/module_manifest.py`` из core: верхний уровень —
строго известный набор ключей, ``entrypoint`` — безопасный относительный
posix-путь к существующему файлу внутри каталога модуля, ``healthcheck`` —
command (shell-строка без интерполяций или argv), http или tcp.

Здесь нет сети и нет запуска entrypoint/healthcheck: исполнение модулей —
зона ответственности шины (``fah_connection.executor``).
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import stat
import sys
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import urlsplit

from .errors import ManifestError, RegistryValidationError

__all__ = ["ManifestError", "RegistryValidationError", "load_manifest", "parse_manifest"]

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")
SECRET_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
EVENT_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,126}$")
EVENT_SUBSCRIBE_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,126}(\.\*)?$")

KINDS = ("connector", "ui", "workflow")

ALLOWED_TOP_KEYS = frozenset(
    {
        "name",
        "kind",
        "entrypoint",
        "enabled",
        "subscribe",
        "publish",
        "required_secrets",
        "healthcheck",
    }
)
REQUIRED_TOP_KEYS = ("name", "kind", "entrypoint", "healthcheck")

MAX_MANIFEST_BYTES = 256 * 1024
MAX_SCAN_DEPTH = 24
MAX_LIST_ITEMS = 64
MAX_ENTRYPOINT_LENGTH = 512
MAX_TIMEOUT_SECONDS = 30.0
DEFAULT_TIMEOUT_SECONDS = 5.0

# Секретоподобные КЛЮЧИ (любая глубина); required_secrets — единственное
# разрешённое исключение, это имена, а не значения.
_SECRET_KEY_RE = re.compile(
    r"(?i)(?<![a-z0-9])"
    r"(?:api[_-]?key|apikey|passw(?:or)?d|secret|token|private[_-]?key|"
    r"access[_-]?key|credential|bearer|auth)"
    r"(?![a-z0-9])"
)
# Встроенные секретоподобные ЗНАЧЕНИЯ (любая строка документа).
_SECRET_VALUE_PATTERNS = (
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"\b(?:ghp|gho|ghs|ghu|ghr)_[A-Za-z0-9]{16,}\b"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bsk-(?:ant-)?[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"\bglpat-[A-Za-z0-9_-]{15,}\b"),
    re.compile(r"\bnpm_[A-Za-z0-9]{30,}\b"),
    re.compile(r"\bBearer\s+[A-Za-z0-9._~+/-]{15,}\b"),
    re.compile(
        r"(?i)\b(?:api[_-]?key|apikey|token|password|passwd|secret|"
        r"access[_-]?token)\b\s*[:=]\s*\S{6,}"
    ),
    re.compile(
        r"(?i)[?&](?:token|api[_-]?key|apikey|secret|password|access[_-]?token)="
    ),
)


def _yaml():  # type: ignore[no-untyped-def]
    try:
        import yaml
    except ImportError as exc:  # pragma: no cover - зависимость объявлена в requirements.txt
        raise ManifestError(f"PyYAML: {exc}") from exc
    return yaml


def _load_yaml_strict(text: str) -> Any:
    """safe_load + отказ от дубликатов ключей (PyYAML молча схлопывает их)."""
    yaml = _yaml()

    class _StrictLoader(yaml.SafeLoader):
        def compose_node(self, parent: Any, index: Any) -> Any:
            # Alias раскрывается при загрузке и может раздуть документ
            # экспоненциально (billion laughs) даже из файла в 256 КБ.
            if self.check_event(yaml.events.AliasEvent):
                event = self.peek_event()
                raise yaml.YAMLError(
                    f"YAML alias *{event.anchor} запрещён в module.yml: "
                    "anchors/aliases могут раскрываться экспоненциально (fail-closed)"
                )
            return super().compose_node(parent, index)

    def _construct_mapping(loader: Any, node: Any, deep: bool = False) -> Any:
        seen: set[Any] = set()
        for key_node, _ in node.value:
            key = getattr(key_node, "value", key_node)
            if key in seen:
                raise yaml.YAMLError(f"duplicate mapping key {key!r}")
            seen.add(key)
        return yaml.SafeLoader.construct_mapping(loader, node, deep)

    _StrictLoader.add_constructor(
        yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping
    )
    return yaml.load(text, Loader=_StrictLoader)


def _read_text(path: Path, limit: int) -> str:
    """Прочитать module.yml, не доверяя его размеру и типу.

    Лимит и проверка «обычный файл» выполняются ДО выделения памяти: иначе
    adversarial module.yml (гигабайты, рост во время чтения, FIFO или
    устройство вроде /dev/zero) съедает память или вешает валидатор.
    O_NONBLOCK нужен, чтобы открытие FIFO не блокировалось навсегда.
    """
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
    except OSError as exc:
        raise ManifestError(f"{path}: не читается: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ManifestError(
                f"{path}: не обычный файл (fail-closed): module.yml должен быть "
                "регулярным файлом, не FIFO/устройством/каталогом"
            )
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            raw = handle.read(limit + 1)
    except OSError as exc:
        raise ManifestError(f"{path}: не читается: {exc}") from exc
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > limit:
        raise ManifestError(
            f"{path}: файл слишком большой (> {limit} байт, fail-closed)"
        )
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ManifestError(f"{path}: не UTF-8: {exc}") from exc


def _scan_no_secrets(node: Any, where: str, depth: int = 0) -> None:
    """Секретоподобные ключи/значения запрещены на ЛЮБОЙ глубине."""
    if depth > MAX_SCAN_DEPTH:
        raise ManifestError(f"{where}: вложенность глубже {MAX_SCAN_DEPTH} (fail-closed)")
    if isinstance(node, dict):
        for key, value in node.items():
            if not isinstance(key, str):
                raise ManifestError(f"{where}: ключ YAML не строка: {key!r}")
            if key.lower() != "required_secrets" and _SECRET_KEY_RE.search(key):
                raise ManifestError(
                    f"{where}: запрещённое секретоподобное поле {key!r} "
                    "(значения секретов в манифесте запрещены; только имена "
                    "в required_secrets)"
                )
            _scan_no_secrets(value, f"{where}.{key}", depth + 1)
    elif isinstance(node, list):
        for index, item in enumerate(node):
            _scan_no_secrets(item, f"{where}[{index}]", depth + 1)
    elif isinstance(node, str):
        for pattern in _SECRET_VALUE_PATTERNS:
            if pattern.search(node):
                raise ManifestError(
                    f"{where}: строка похожа на встроенный секрет "
                    f"({pattern.pattern!r}; fail-closed)"
                )


def _string_list(value: Any, field: str, where: str) -> list[str]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ManifestError(f"{where}: {field} должен быть списком строк")
    if len(value) > MAX_LIST_ITEMS:
        raise ManifestError(
            f"{where}: {field}: больше {MAX_LIST_ITEMS} элементов (fail-closed)"
        )
    dupes = sorted({item for item in value if value.count(item) > 1})
    if dupes:
        raise ManifestError(f"{where}: {field}: дубликаты: {', '.join(dupes)}")
    return list(value)


def _string_list_pattern(
    value: Any, field: str, where: str, pattern: re.Pattern[str], hint: str
) -> list[str]:
    items = _string_list(value, field, where)
    for item in items:
        if not pattern.fullmatch(item):
            raise ManifestError(f"{where}: {field}: недопустимый элемент {item!r} ({hint})")
    return items


def _int_field(value: Any, field: str, where: str, low: int, high: int, default: int) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise ManifestError(f"{where}: {field} должен быть целым числом")
    if not low <= value <= high:
        raise ManifestError(f"{where}: {field} вне диапазона {low}..{high}")
    return value


def _timeout_field(value: Any, where: str) -> float:
    if value is None:
        return DEFAULT_TIMEOUT_SECONDS
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ManifestError(f"{where}: timeout_seconds должен быть числом")
    try:
        timeout = float(value)
    except (OverflowError, ValueError):
        # int-гигант из YAML (10**400) кидает сырой OverflowError мимо
        # ManifestError: fail-closed отказ контракта, как и для NaN/Inf.
        raise ManifestError(
            f"{where}: timeout_seconds вне диапазона (0, {MAX_TIMEOUT_SECONDS}]"
        ) from None
    if not math.isfinite(timeout) or not 0 < timeout <= MAX_TIMEOUT_SECONDS:
        raise ManifestError(
            f"{where}: timeout_seconds вне диапазона (0, {MAX_TIMEOUT_SECONDS}]"
        )
    return timeout


def _validate_command(command: str, where: str, secrets: list[str]) -> None:
    """Shell-строка healthcheck: интерполяции и секреты запрещены контрактом."""
    if not isinstance(command, str) or not command.strip():
        raise ManifestError(f"{where}: command должен быть непустой строкой")
    if "\x00" in command or "\n" in command or "\r" in command:
        raise ManifestError(
            f"{where}: command не должен содержать перевод строки/NUL "
            "(многословные команды — через argv)"
        )
    if "$" in command:
        raise ManifestError(
            f"{where}: '$' в healthcheck-команде запрещён — интерполяция "
            "окружения (в т.ч. секретов) недопустима (fail-closed)"
        )
    if "`" in command:
        raise ManifestError(f"{where}: backtick в healthcheck-команде запрещён (fail-closed)")
    for secret in secrets:
        if re.search(rf"(?<![A-Za-z0-9_]){re.escape(secret)}(?![A-Za-z0-9_])", command):
            raise ManifestError(
                f"{where}: healthcheck ссылается на секрет {secret} — "
                "healthcheck не имеет доступа к секретам (fail-closed)"
            )


def _validate_http(hc: dict[str, Any], where: str) -> dict[str, Any]:
    unknown = sorted(set(hc) - {"type", "url", "expect_status", "timeout_seconds"})
    if unknown:
        raise ManifestError(f"{where}: неизвестные ключи http-healthcheck: {', '.join(unknown)}")
    url = hc.get("url")
    if not isinstance(url, str) or not url.strip():
        raise ManifestError(f"{where}: http-healthcheck требует url (строка)")
    if any(ch.isspace() for ch in url):
        raise ManifestError(f"{where}: url не должен содержать пробелов")
    try:
        parts = urlsplit(url)
    except ValueError as exc:
        raise ManifestError(f"{where}: невалидный url: {exc}") from exc
    if parts.scheme not in ("http", "https"):
        raise ManifestError(f"{where}: url должен быть http/https, пришёл {parts.scheme!r}")
    if not parts.netloc:
        raise ManifestError(f"{where}: url без хоста: {url!r}")
    if "@" in parts.netloc:
        raise ManifestError(f"{where}: userinfo (логин:пароль) в url запрещён (fail-closed)")
    expect_status = _int_field(hc.get("expect_status"), "expect_status", where, 100, 599, 200)
    timeout = _timeout_field(hc.get("timeout_seconds"), where)
    return {
        "type": "http",
        "url": url,
        "expect_status": expect_status,
        "timeout_seconds": timeout,
    }


def _validate_tcp(hc: dict[str, Any], where: str) -> dict[str, Any]:
    unknown = sorted(set(hc) - {"type", "host", "port", "timeout_seconds"})
    if unknown:
        raise ManifestError(f"{where}: неизвестные ключи tcp-healthcheck: {', '.join(unknown)}")
    host = hc.get("host")
    if (
        not isinstance(host, str)
        or not re.fullmatch(r"[A-Za-z0-9._-]{1,253}", host)
        or ".." in host
    ):
        raise ManifestError(f"{where}: tcp-healthcheck требует host (имя хоста/IP без пробелов)")
    port = _int_field(hc.get("port"), "port", where, 1, 65535, 0)
    if port == 0:
        raise ManifestError(f"{where}: tcp-healthcheck требует port (1..65535)")
    timeout = _timeout_field(hc.get("timeout_seconds"), where)
    return {"type": "tcp", "host": host, "port": port, "timeout_seconds": timeout}


def _validate_healthcheck(value: Any, where: str, secrets: list[str]) -> dict[str, Any]:
    if value is None:
        raise ManifestError(
            f"{where}: healthcheck обязателен (command-строка, argv, http или tcp)"
        )
    if isinstance(value, str):
        _validate_command(value, where, secrets)
        return {"type": "command", "command": value}
    if not isinstance(value, dict):
        raise ManifestError(
            f"{where}: healthcheck должен быть строкой или mapping, пришёл "
            f"{type(value).__name__}"
        )
    hc_type = value.get("type")
    if not isinstance(hc_type, str):
        raise ManifestError(f"{where}: healthcheck требует type (строка)")
    if hc_type == "command":
        unknown = sorted(set(value) - {"type", "command", "argv"})
        if unknown:
            raise ManifestError(
                f"{where}: неизвестные ключи command-healthcheck: {', '.join(unknown)}"
            )
        command, argv = value.get("command"), value.get("argv")
        if (command is None) == (argv is None):
            raise ManifestError(
                f"{where}: command-healthcheck требует ровно одно из command / argv"
            )
        if command is not None:
            _validate_command(command, where, secrets)
            return {"type": "command", "command": command}
        if (
            not isinstance(argv, list)
            or not argv
            or any(not isinstance(item, str) or not item for item in argv)
            or len(argv) > MAX_LIST_ITEMS
        ):
            raise ManifestError(f"{where}: argv должен быть непустым списком непустых строк")
        for secret in secrets:
            if secret in argv:
                raise ManifestError(
                    f"{where}: argv healthcheck ссылается на секрет {secret} — "
                    "healthcheck не имеет доступа к секретам (fail-closed)"
                )
        return {"type": "command", "argv": list(argv)}
    if hc_type == "http":
        return _validate_http(value, where)
    if hc_type == "tcp":
        return _validate_tcp(value, where)
    raise ManifestError(
        f"{where}: неизвестный тип healthcheck {hc_type!r} (допустимо: command, http, tcp)"
    )


def _validate_entrypoint(value: Any, module_dir: Path, where: str) -> str:
    """Безопасный относительный путь внутрь модуля; файл обязан существовать."""
    if not isinstance(value, str) or not value.strip():
        raise ManifestError(f"{where}: entrypoint должен быть непустой строкой")
    if len(value) > MAX_ENTRYPOINT_LENGTH:
        raise ManifestError(f"{where}: entrypoint длиннее {MAX_ENTRYPOINT_LENGTH} символов")
    if "\x00" in value:
        raise ManifestError(f"{where}: NUL в entrypoint (fail-closed)")
    if "\\" in value:
        raise ManifestError(f"{where}: обратные слэши в entrypoint запрещены: {value!r}")
    if re.match(r"^[A-Za-z]:", value):
        raise ManifestError(f"{where}: Windows-путь в entrypoint запрещён: {value!r}")
    if value.startswith(("/", "./")) or PurePosixPath(value).is_absolute():
        raise ManifestError(
            f"{where}: entrypoint должен быть относительным путём без "
            f"'./'-префикса: {value!r}"
        )
    parts = PurePosixPath(value).parts
    if not parts or any(part in ("..", ".") for part in parts):
        raise ManifestError(f"{where}: traversal в entrypoint запрещён: {value!r}")
    root = module_dir.resolve()
    target = (module_dir / value).resolve()
    if root not in target.parents:
        raise ManifestError(
            f"{where}: entrypoint {value!r} выходит за пределы модуля "
            "(traversal/symlink, fail-closed)"
        )
    if not target.is_file():
        raise ManifestError(f"{where}: файл entrypoint {value!r} не найден в модуле ({target})")
    return value


def validate_manifest(
    data: Any,
    *,
    module_dir: str | Path = ".",
    where: str = "module.yml",
) -> dict[str, Any]:
    """Провалидировать уже разобранный YAML и вернуть нормализованный manifest."""
    if not isinstance(data, dict):
        raise ManifestError(
            f"{where}: верхний уровень манифеста должен быть mapping, пришёл "
            f"{type(data).__name__}"
        )
    for key in data:
        if not isinstance(key, str):
            raise ManifestError(f"{where}: ключ манифеста не строка: {key!r}")

    _scan_no_secrets(data, where)

    unknown = sorted(set(data) - ALLOWED_TOP_KEYS)
    if unknown:
        raise ManifestError(
            f"{where}: неизвестные ключи манифеста: {', '.join(unknown)} (fail-closed)"
        )
    missing = [key for key in REQUIRED_TOP_KEYS if key not in data]
    if missing:
        raise ManifestError(f"{where}: отсутствуют обязательные ключи: {', '.join(missing)}")

    name = data["name"]
    if not isinstance(name, str) or not NAME_RE.fullmatch(name):
        raise ManifestError(f"{where}: name {name!r} не подходит под {NAME_RE.pattern}")
    kind = data["kind"]
    if not isinstance(kind, str) or kind not in KINDS:
        raise ManifestError(f"{where}: kind {kind!r} не из {', '.join(KINDS)}")
    entrypoint = _validate_entrypoint(data["entrypoint"], Path(module_dir), where)
    enabled = data.get("enabled", True)
    if not isinstance(enabled, bool):
        raise ManifestError(
            f"{where}: enabled должен быть bool (true/false), пришёл {type(enabled).__name__}"
        )
    subscribe = _string_list_pattern(
        data.get("subscribe", []),
        "subscribe",
        where,
        EVENT_SUBSCRIBE_RE,
        "имя события шины, хвостовой wildcard '.*' разрешён",
    )
    publish = _string_list_pattern(
        data.get("publish", []),
        "publish",
        where,
        EVENT_NAME_RE,
        "точное имя события шины, wildcard запрещён",
    )
    required_secrets = _string_list_pattern(
        data.get("required_secrets", []),
        "required_secrets",
        where,
        SECRET_NAME_RE,
        "только ИМЯ секрета [A-Z][A-Z0-9_]*, никаких значений",
    )
    healthcheck = _validate_healthcheck(data["healthcheck"], where, required_secrets)
    return {
        "name": name,
        "kind": kind,
        "entrypoint": entrypoint,
        "enabled": enabled,
        "subscribe": subscribe,
        "publish": publish,
        "required_secrets": required_secrets,
        "healthcheck": healthcheck,
    }


def parse_manifest(
    text: str,
    *,
    module_dir: str | Path = ".",
    where: str = "module.yml",
) -> dict[str, Any]:
    """Разобрать и провалидировать текст module.yml."""
    try:
        data = _load_yaml_strict(text)
    except ManifestError:
        raise
    except Exception as exc:  # noqa: BLE001 - yaml.YAMLError и прочее
        raise ManifestError(f"{where}: invalid YAML: {exc}") from exc
    return validate_manifest(data, module_dir=module_dir, where=where)


def load_manifest(path: str | Path) -> dict[str, Any]:
    """Прочитать и провалидировать ``module.yml``; вернуть нормализованный dict."""
    manifest_path = Path(path)
    text = _read_text(manifest_path, MAX_MANIFEST_BYTES)
    return parse_manifest(
        text,
        module_dir=manifest_path.resolve().parent,
        where=str(manifest_path),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate a FAH leaf module.yml")
    parser.add_argument("manifest", nargs="?", default="module.yml")
    parser.add_argument("--json", action="store_true", help="print normalized manifest")
    args = parser.parse_args(argv)
    try:
        module = load_manifest(args.manifest)
    except (OSError, RegistryValidationError) as exc:
        parser.exit(2, f"module manifest invalid: {exc}\n")
    if args.json:
        print(json.dumps(module, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(f"module manifest ok: {module['name']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
