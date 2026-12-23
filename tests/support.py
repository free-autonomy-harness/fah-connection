"""Общие помощники тестов fah-connection: временные модули и реестры."""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any, Iterable

import yaml

ROOT = Path(__file__).resolve().parents[1]


def run_git(*args: str, cwd: Path) -> str:
    """git без сети и без глобального конфига; identity задаётся явно."""
    result = subprocess.run(
        [
            "git",
            "-c",
            "user.name=fah-test",
            "-c",
            "user.email=fah-test@example.com",
            *args,
        ],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


class GitModuleFixture:
    """Локальный git-репозиторий leaf-модуля для офлайн-тестов loader.

    Публикуется как bare-репозиторий ``<base>/<owner>/<name>.git``; URL для
    загрузчика собирается из ``remote_base = base.as_uri()`` (file://), поэтому
    тесты не ходят в сеть.
    """

    def __init__(self, base: Path, repo: str = "test/sample", work_name: str = "work") -> None:
        self.base = base
        self.repo = repo
        self.work = base / work_name
        self.work.mkdir(parents=True)
        run_git("init", "--quiet", cwd=self.work)

    def commit(self, files: dict[str, str], message: str = "commit") -> str:
        for rel, content in files.items():
            target = self.work / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
        run_git("add", "-A", cwd=self.work)
        run_git("commit", "--quiet", "-m", message, cwd=self.work)
        return run_git("rev-parse", "HEAD", cwd=self.work)

    def commit_symlink(self, link: str, target: str, message: str = "symlink") -> str:
        path = self.work / link
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_symlink() or path.exists():
            path.unlink()
        os.symlink(target, path)
        run_git("add", "-A", cwd=self.work)
        run_git("commit", "--quiet", "-m", message, cwd=self.work)
        return run_git("rev-parse", "HEAD", cwd=self.work)

    def publish(self) -> str:
        bare = self.base / f"{self.repo}.git"
        if bare.exists():
            run_git("push", "--quiet", "--force", str(bare), "HEAD:refs/heads/main", cwd=self.work)
        else:
            bare.parent.mkdir(parents=True, exist_ok=True)
            run_git("clone", "--bare", "--quiet", str(self.work), str(bare), cwd=self.base)
        return self.repo

    @property
    def remote_base(self) -> str:
        return self.base.as_uri()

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
