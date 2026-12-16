"""Общие помощники тестов fah-connection: временные модули и реестры."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable

import yaml

ROOT = Path(__file__).resolve().parents[1]

RECORD_SCRIPT = """\
import json
import os
import sys


def main() -> int:
    if "--healthcheck" in sys.argv[1:]:
        return 0
    raw = sys.stdin.read()
    event = json.loads(raw) if raw.strip() else {}
    record = {"event": event, "env": dict(os.environ)}
    with open("record.jsonl", "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False) + "\\n")
    return 0


raise SystemExit(main())
"""

CRASH_SCRIPT = """\
import sys

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
print("boom", file=sys.stderr)
raise SystemExit(1)
"""

SLEEP_SCRIPT = """\
import sys
import time

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
time.sleep(10)
"""

UNHEALTHY_SCRIPT = """\
import sys

raise SystemExit(1 if "--healthcheck" in sys.argv[1:] else 0)
"""

LEAK_SCRIPT = """\
import os
import sys

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
secret = os.environ.get("FAH_TEST_SECRET", "")
print(f"stdout:{secret}")
print(f"stderr:{secret}", file=sys.stderr)
"""

# Падает при первом запуске и доставляет при повторном: проверка до-доставки.
FLAKY_SCRIPT = """\
import json
import os
import sys

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
raw = sys.stdin.read()
if not os.path.exists("failed-once.marker"):
    open("failed-once.marker", "w").close()
    raise SystemExit(1)
with open("record.jsonl", "a", encoding="utf-8") as handle:
    event = json.loads(raw) if raw.strip() else {}
    handle.write(json.dumps({"event": event}, ensure_ascii=False) + "\\n")
raise SystemExit(0)
"""


def write_module(
    directory: str | Path,
    name: str,
    script: str,
    *,
    entrypoint: str = "run.py",
    subscribe: Iterable[str] = ("daily_digest",),
    required_secrets: Iterable[str] = (),
    enabled: bool = True,
    healthcheck: dict[str, Any] | None = None,
) -> Path:
    module_dir = Path(directory) / "modules" / name
    target = module_dir / entrypoint
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(script, encoding="utf-8")
    manifest = {
        "name": name,
        "kind": "workflow",
        "entrypoint": entrypoint,
        "enabled": enabled,
        "subscribe": list(subscribe),
        "publish": [],
        "required_secrets": list(required_secrets),
        "healthcheck": healthcheck
        or {"type": "command", "argv": ["python3", entrypoint, "--healthcheck"]},
    }
    (module_dir / "module.yml").write_text(
        yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8"
    )
    return module_dir


def registry_entry(
    name: str,
    *,
    manifest: str | None = None,
    repo: str | None = None,
    enabled: bool = True,
) -> dict[str, Any]:
    return {
        "name": name,
        "repo": repo or f"test/{name}",
        "manifest": manifest or f"modules/{name}/module.yml",
        "enabled": enabled,
    }


def write_registry(directory: str | Path, entries: list[dict[str, Any]]) -> Path:
    path = Path(directory) / "modules.json"
    path.write_text(
        json.dumps({"version": 1, "modules": entries}, indent=2), encoding="utf-8"
    )
    return path
