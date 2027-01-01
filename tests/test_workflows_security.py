"""Security and hardening audit tests for .github/workflows/*.yml."""

from __future__ import annotations

import re
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS_DIR = ROOT / ".github" / "workflows"
SHA40_RE = re.compile(r"^[^@\s]+@[0-9a-f]{40}$")
EXPR_RE = re.compile(r"\$\{\{.*?\}\}", re.DOTALL)
TOJSON_SECRETS_RE = re.compile(r"tojson\s*\(\s*secrets\s*\)", re.IGNORECASE)


def _load_workflows() -> list[tuple[Path, str, dict]]:
    files = sorted(WORKFLOWS_DIR.glob("*.yml")) + sorted(WORKFLOWS_DIR.glob("*.yaml"))
    result = []
    for path in files:
        text = path.read_text(encoding="utf-8")
        doc = yaml.safe_load(text)
        result.append((path, text, doc))
    return result


class TestWorkflowsSecurity(unittest.TestCase):
    """Enforce supply-chain, permissions, injection, secret, and timeout rules."""

    def test_workflows_exist(self) -> None:
        workflows = _load_workflows()
        self.assertGreaterEqual(len(workflows), 2)

    def test_all_actions_pinned_to_40_char_sha(self) -> None:
        for path, _, doc in _load_workflows():
            jobs = doc.get("jobs", {})
            for job_name, job in jobs.items():
                for idx, step in enumerate(job.get("steps", [])):
                    uses = step.get("uses")
                    if not uses or uses.startswith("./"):
                        continue
                    with self.subTest(workflow=path.name, job=job_name, step=idx, uses=uses):
                        self.assertRegex(
                            uses,
                            SHA40_RE,
                            f"{path.name}:{job_name} step {idx} uses unpinned action: {uses!r}",
                        )

    def test_minimal_permissions_defined(self) -> None:
        for path, _, doc in _load_workflows():
            with self.subTest(workflow=path.name):
                top_perms = doc.get("permissions")
                self.assertIsInstance(
                    top_perms,
                    dict,
                    f"{path.name} must define explicit mapping for top-level permissions",
                )
                self.assertNotEqual(top_perms, {})
                for job_name, job in doc.get("jobs", {}).items():
                    job_perms = job.get("permissions")
                    if job_perms is not None:
                        self.assertIsInstance(
                            job_perms,
                            dict,
                            f"{path.name}:{job_name} permissions must be a mapping",
                        )

    def test_no_expression_injection_in_run_steps(self) -> None:
        for path, _, doc in _load_workflows():
            for job_name, job in doc.get("jobs", {}).items():
                for idx, step in enumerate(job.get("steps", [])):
                    run_cmd = step.get("run")
                    if not run_cmd:
                        continue
                    with self.subTest(workflow=path.name, job=job_name, step=idx):
                        matches = EXPR_RE.findall(run_cmd)
                        self.assertEqual(
                            matches,
                            [],
                            f"{path.name}:{job_name} step {idx} interpolates expression in run: {matches}",
                        )

    def test_no_tojson_secrets(self) -> None:
        for path, text, _ in _load_workflows():
            with self.subTest(workflow=path.name):
                self.assertIsNone(
                    TOJSON_SECRETS_RE.search(text),
                    f"{path.name} must not serialize secrets with toJSON(secrets)",
                )

    def test_all_jobs_have_timeout_minutes(self) -> None:
        for path, _, doc in _load_workflows():
            for job_name, job in doc.get("jobs", {}).items():
                with self.subTest(workflow=path.name, job=job_name):
                    timeout = job.get("timeout-minutes")
                    self.assertIsInstance(
                        timeout,
                        int,
                        f"{path.name}:{job_name} must define integer timeout-minutes",
                    )
                    self.assertGreater(timeout, 0)


if __name__ == "__main__":
    unittest.main()
