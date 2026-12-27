"""Durable event-store (issue fah-core#299): persist→reload, гонка push, fail-closed.

Тесты работают на локальном bare-репозитории (origin) без сети и без GitHub:
клоны конкурируют за один origin, push-конфликт воспроизводится детерминированно
через hook перед первым push.
"""
from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

from fah_connection.durable_store import (
    DurableStoreError,
    GitEventStore,
    GitLedger,
    merge_ledger,
    sanitize_git_output,
)
from fah_connection.bus import EventBus
from fah_connection.event_store import EventStoreError

from support import RECORD_SCRIPT, ROOT, registry_entry, write_module, write_registry

WORKFLOW = ROOT / ".github" / "workflows" / "telegram.yml"


def _git(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args], cwd=str(cwd), check=True, capture_output=True, text=True
    )


def _git_output(cwd: Path, *args: str) -> str:
    return _git(cwd, *args).stdout


class GitOrigin:
    """Временный bare-origin (main) + клоны от него для тестов durable store."""

    def __init__(self, testcase: unittest.TestCase, events: bytes = b"") -> None:
        self._temp = tempfile.TemporaryDirectory()
        testcase.addCleanup(self._temp.cleanup)
        self.base = Path(self._temp.name)
        self.origin = self.base / "origin.git"
        _git(self.base, "init", "--bare", "--quiet", str(self.origin))
        _git(self.origin, "symbolic-ref", "HEAD", "refs/heads/main")
        seed = self.base / "seed"
        _git(self.base, "clone", "--quiet", str(self.origin), str(seed))
        # Реальный .gitignore репозитория: карантин/ack-журнал не должны попадать в commit.
        (seed / ".gitignore").write_text(
            (ROOT / ".gitignore").read_text(encoding="utf-8"), encoding="utf-8"
        )
        (seed / "data").mkdir()
        (seed / "data" / "events.jsonl").write_bytes(events)
        _git(seed, "add", ".")
        _git(
            seed,
            "-c", "user.name=test", "-c", "user.email=test@example.com",
            "commit", "--quiet", "-m", "seed",
        )
        _git(seed, "push", "--quiet", "origin", "HEAD:main")
        self._clones = 0

    def clone(self) -> Path:
        self._clones += 1
        target = self.base / f"clone-{self._clones}"
        _git(self.base, "clone", "--quiet", str(self.origin), str(target))
        return target

    def sha(self) -> str:
        return _git_output(self.origin, "rev-parse", "refs/heads/main").strip()

    def show(self, path: str) -> bytes:
        process = subprocess.run(
            ["git", "show", f"main:{path}"],
            cwd=str(self.origin),
            capture_output=True,
        )
        if process.returncode != 0:
            raise FileNotFoundError(path)
        return process.stdout

    def events(self) -> list[dict]:
        raw = self.show("data/events.jsonl").decode("utf-8")
        return [json.loads(line) for line in raw.splitlines() if line.strip()]

    def commit_paths(self, sha: str = "main") -> list[str]:
        return _git_output(
            self.origin, "show", "--name-only", "--pretty=format:", sha
        ).split()


class DurableAppendTest(unittest.TestCase):
    def setUp(self) -> None:
        self.origin = GitOrigin(self)
        self.store_path = "data/events.jsonl"

    def store(self, clone: Path, *, attempts: int = 3) -> GitEventStore:
        return GitEventStore(
            clone,
            self.store_path,
            branch="main",
            attempts=attempts,
            sleep=lambda _seconds: None,
        )

    def payload(self, **overrides: object) -> dict:
        payload: dict = {
            "type": "publish_dispatched",
            "title": "published",
            "id": "event-1",
            "source": "publish",
        }
        payload.update(overrides)
        return payload

    def race_push(self, writer: GitEventStore, rival: GitEventStore, rival_payload: dict) -> dict:
        """Соперник коммитит и пушит ровно перед первым push писателя."""

        original_run = writer.repo.run
        raced = {"done": False}

        def racing_run(*args: str, **kwargs: object) -> subprocess.CompletedProcess[str]:
            if args and args[0] == "push" and not raced["done"]:
                raced["done"] = True
                rival.append(rival_payload)
            return original_run(*args, **kwargs)

        return {"run": racing_run, "raced": raced}

    def test_append_is_durable_and_reloads_from_fresh_checkout(self) -> None:
        result = self.store(self.origin.clone()).append(
            self.payload(), received_at="2026-01-02T03:04:05.000Z"
        )
        self.assertTrue(result.append.appended)
        self.assertTrue(result.committed)
        self.assertEqual(result.attempts, 1)
        # persist → reload: origin видит ровно то же событие.
        self.assertEqual(self.origin.events(), [result.append.event])
        self.assertEqual(self.origin.commit_paths(), ["data/events.jsonl"])
        author = _git_output(self.origin.origin, "log", "-1", "--format=%an <%ae>", "main")
        self.assertEqual(
            author.strip(),
            "github-actions[bot] <41898282+github-actions[bot]@users.noreply.github.com>",
        )

    def test_duplicate_is_idempotent_and_makes_no_commit(self) -> None:
        self.store(self.origin.clone()).append(self.payload())
        head = self.origin.sha()
        duplicate = self.store(self.origin.clone()).append(
            dict(self.payload(), title="changed")
        )
        self.assertFalse(duplicate.append.appended)
        self.assertFalse(duplicate.committed)
        self.assertEqual(duplicate.sha, head)
        self.assertEqual(self.origin.sha(), head)
        self.assertEqual(len(self.origin.events()), 1)

    def test_parallel_writers_from_same_head_keep_both_events_once(self) -> None:
        writer = self.store(self.origin.clone())
        rival = self.store(self.origin.clone())
        hook = self.race_push(writer, rival, self.payload(id="event-a"))
        with mock.patch.object(writer.repo, "run", new=hook["run"]):
            result = writer.append(self.payload(id="event-b"))
        self.assertTrue(hook["raced"]["done"])
        self.assertTrue(result.append.appended)
        self.assertEqual(result.attempts, 2)
        self.assertEqual(
            sorted(event["id"] for event in self.origin.events()),
            ["event-a", "event-b"],
        )

    def test_parallel_same_event_is_not_duplicated(self) -> None:
        writer = self.store(self.origin.clone())
        rival = self.store(self.origin.clone())
        hook = self.race_push(writer, rival, self.payload())
        with mock.patch.object(writer.repo, "run", new=hook["run"]):
            result = writer.append(self.payload())
        self.assertTrue(hook["raced"]["done"])
        self.assertFalse(result.append.appended)
        self.assertFalse(result.committed)
        self.assertEqual(result.attempts, 2)
        self.assertEqual(len(self.origin.events()), 1)

    def test_push_exhaustion_fails_closed_without_remote_change(self) -> None:
        head = self.origin.sha()
        store = self.store(self.origin.clone(), attempts=2)
        real_run = store.repo.run

        def failing_push(*args: str, **kwargs: object) -> subprocess.CompletedProcess[str]:
            if args and args[0] == "push":
                return subprocess.CompletedProcess(
                    ["git", *args], 1, "", "! [rejected] main -> main (non-fast-forward)"
                )
            return real_run(*args, **kwargs)

        with mock.patch.object(store.repo, "run", new=failing_push):
            with self.assertRaises(DurableStoreError):
                store.append(self.payload())
        self.assertEqual(self.origin.sha(), head)

    def test_corrupted_store_fails_closed_and_does_not_commit(self) -> None:
        broken = GitOrigin(self, events=b"not-json\n")
        head = broken.sha()
        with self.assertRaises(EventStoreError):
            self.store(broken.clone()).append(self.payload())
        self.assertEqual(broken.sha(), head)

    def test_secret_values_never_reach_the_durable_store(self) -> None:
        secret = "super-secret-value-123"
        result = self.store(self.origin.clone()).append(
            self.payload(
                title=f"leaked {secret}",
                detail="token=abc",
                url="https://example.com/cb?token=abc123&x=1",
            ),
            secret_values=[secret],
        )
        content = self.origin.show("data/events.jsonl").decode("utf-8")
        self.assertNotIn(secret, content)
        self.assertNotIn("abc123", content)
        self.assertIn("***", content)
        self.assertNotIn(secret, json.dumps(result.append.event))

    def test_quarantine_tail_is_never_committed(self) -> None:
        kept = json.dumps({"type": "daily_digest", "title": "kept", "id": "kept-1"})
        origin = GitOrigin(self, events=(kept + "\n").encode() + b'{"type": "daily_digest", "tor')
        clone = origin.clone()
        result = self.store(clone).append(self.payload())
        self.assertTrue(result.committed)
        self.assertTrue((clone / "data" / "events.jsonl.quarantine").exists())
        self.assertEqual(origin.commit_paths(), ["data/events.jsonl"])
        self.assertEqual([event["id"] for event in origin.events()], ["kept-1", "event-1"])

    def test_unexpected_worktree_change_fails_closed(self) -> None:
        clone = self.origin.clone()
        (clone / "unexpected.txt").write_text("dirty", encoding="utf-8")
        with self.assertRaises(DurableStoreError):
            self.store(clone).append(self.payload())
        self.assertEqual(self.origin.events(), [])

    def test_invalid_payload_does_not_touch_the_store(self) -> None:
        head = self.origin.sha()
        with self.assertRaises(Exception) as caught:
            self.store(self.origin.clone()).append({"type": "broken"})
        self.assertEqual(caught.exception.__class__.__name__, "EventValidationError")
        self.assertEqual(self.origin.sha(), head)


class DurableLedgerTest(unittest.TestCase):
    LEDGER = "data/events.jsonl.delivery"

    def setUp(self) -> None:
        self.origin = GitOrigin(self)
        self.name = "a" * 64 + ".json"
        self.identity = ["id", "event-1"]

    def ledger(self, clone: Path, *, attempts: int = 3) -> GitLedger:
        return GitLedger(
            clone,
            self.LEDGER,
            branch="main",
            attempts=attempts,
            sleep=lambda _seconds: None,
        )

    def write_ledger(
        self, clone: Path, received: dict[str, str], *, name: str | None = None,
        identity: list[str] | None = None,
    ) -> Path:
        target = clone / self.LEDGER / (name or self.name)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            json.dumps(
                {"identity": identity or self.identity, "received_by": received},
                sort_keys=True,
            )
            + "\n",
            encoding="utf-8",
        )
        return target

    def stored(self) -> dict:
        return json.loads(self.origin.show(f"{self.LEDGER}/{self.name}"))

    def test_ledger_is_committed_and_reloads(self) -> None:
        clone = self.origin.clone()
        self.write_ledger(clone, {"telegram": "delivered"})
        result = self.ledger(clone).commit()
        self.assertTrue(result.committed)
        self.assertEqual(result.paths, (f"{self.LEDGER}/{self.name}",))
        self.assertEqual(self.stored()["received_by"], {"telegram": "delivered"})

    def test_ledger_merges_with_remote_after_push_race(self) -> None:
        remote = self.origin.clone()
        self.write_ledger(remote, {"telegram": "delivered"})
        local = self.origin.clone()
        self.write_ledger(local, {"hello-export": "delivered"})
        committed = self.ledger(local)
        original_run = committed.repo.run
        raced = {"done": False}

        def racing_run(*args: str, **kwargs: object) -> subprocess.CompletedProcess[str]:
            if args and args[0] == "push" and not raced["done"]:
                raced["done"] = True
                self.ledger(remote).commit()
            return original_run(*args, **kwargs)

        with mock.patch.object(committed.repo, "run", new=racing_run):
            result = committed.commit()
        self.assertTrue(raced["done"])
        self.assertEqual(result.attempts, 2)
        self.assertEqual(
            self.stored()["received_by"],
            {"telegram": "delivered", "hello-export": "delivered"},
        )

    def test_ledger_identity_conflict_fails_closed(self) -> None:
        remote = self.origin.clone()
        self.write_ledger(remote, {"telegram": "delivered"})
        self.assertTrue(self.ledger(remote).commit().committed)
        head = self.origin.sha()
        local = self.origin.clone()
        self.write_ledger(
            local, {"telegram": "delivered"}, identity=["id", "other-event"]
        )
        with self.assertRaises(DurableStoreError):
            self.ledger(local).commit()
        self.assertEqual(self.origin.sha(), head)

    def test_corrupted_remote_ledger_fails_closed(self) -> None:
        remote = self.origin.clone()
        target = remote / self.LEDGER / self.name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("not-json\n", encoding="utf-8")
        _git(remote, "add", ".")
        _git(remote, "-c", "user.name=test", "-c", "user.email=test@example.com",
             "commit", "--quiet", "-m", "broken ledger")
        _git(remote, "push", "--quiet", "origin", "HEAD:main")
        head = self.origin.sha()
        local = self.origin.clone()
        self.write_ledger(local, {"telegram": "delivered"})
        with self.assertRaises(DurableStoreError):
            self.ledger(local).commit()
        self.assertEqual(self.origin.sha(), head)

    def test_empty_ledger_is_a_noop(self) -> None:
        result = self.ledger(self.origin.clone()).commit()
        self.assertFalse(result.committed)
        self.assertEqual(result.attempts, 0)

    def test_empty_ledger_file_from_bus_is_ignored(self) -> None:
        # bus создаёт файл через open(a+b) даже когда доставлять нечего.
        clone = self.origin.clone()
        target = clone / self.LEDGER / self.name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"")
        result = self.ledger(clone).commit()
        self.assertFalse(result.committed)
        self.assertEqual(result.attempts, 0)
        self.assertFalse(target.exists())
        with self.assertRaises(FileNotFoundError):
            self.origin.show(f"{self.LEDGER}/{self.name}")

    def test_modified_tracked_ledger_is_merged_after_sync(self) -> None:
        # Артефакт перезаписывает уже закоммиченный (tracked) ledger-файл.
        seed = self.origin.clone()
        self.write_ledger(seed, {"telegram": "delivered"})
        self.assertTrue(self.ledger(seed).commit().committed)
        local = self.origin.clone()
        self.write_ledger(local, {"telegram": "delivered", "hello-export": "delivered"})
        result = self.ledger(local).commit()
        self.assertTrue(result.committed)
        self.assertEqual(
            self.stored()["received_by"],
            {"telegram": "delivered", "hello-export": "delivered"},
        )

    def test_merge_keeps_delivered_sticky(self) -> None:
        current = (
            json.dumps({"identity": self.identity, "received_by": {"telegram": "delivered"}})
            + "\n"
        ).encode()
        incoming = (
            json.dumps({"identity": self.identity, "received_by": {"telegram": "error"}})
            + "\n"
        ).encode()
        merged = json.loads(merge_ledger(current, incoming, self.name))
        self.assertEqual(merged["received_by"], {"telegram": "delivered"})


class DurableStoreCliTest(unittest.TestCase):
    def test_invalid_payload_exits_zero_with_invalid_status(self) -> None:
        from fah_connection.durable_store import main

        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "github-output"
            environment = {"EVENT_JSON": "not json", "GITHUB_OUTPUT": str(output)}
            with mock.patch.dict(os.environ, environment):
                self.assertEqual(main(["append", "--repo", temp]), 0)
            self.assertIn("status=invalid", output.read_text(encoding="utf-8"))

    def test_corrupted_store_exits_nonzero(self) -> None:
        from fah_connection.durable_store import main

        origin = GitOrigin(self, events=b"not-json\n")
        clone = origin.clone()
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "github-output"
            environment = {
                "EVENT_JSON": json.dumps({"type": "daily_digest", "title": "daily"}),
                "GITHUB_OUTPUT": str(output),
            }
            with mock.patch.dict(os.environ, environment):
                code = main(
                    ["append", "--repo", str(clone), "--branch", "main", "--attempts", "2"]
                )
            self.assertEqual(code, 1)
            self.assertIn("status=failed", output.read_text(encoding="utf-8"))

    def test_git_output_sanitizes_url_credentials(self) -> None:
        sanitized = sanitize_git_output(
            "fatal: unable to access 'https://x-access-token:secret@github.com/o/r.git'"
        )
        self.assertNotIn("secret", sanitized)
        self.assertIn("https://***@github.com/o/r.git", sanitized)


class DurableStoreCliSecretRedactionTest(unittest.TestCase):
    """CLI append чистит секреты так же, как Bus-путь (без ручной передачи)."""

    def setUp(self) -> None:
        self.origin = GitOrigin(self)

    def test_cli_append_redacts_secret_values_from_registry_env(self) -> None:
        from fah_connection.durable_store import main

        secret = "super-secret-value-456"
        clone = self.origin.clone()
        module_dir = write_module(
            clone, "probe", RECORD_SCRIPT, required_secrets=["FAH_TEST_SECRET"]
        )
        write_registry(
            clone, [registry_entry("probe", manifest="modules/probe/module.yml")]
        )
        _git(clone, "add", ".")
        _git(
            clone,
            "-c", "user.name=test", "-c", "user.email=test@example.com",
            "commit", "--quiet", "-m", "registry",
        )
        _git(clone, "push", "--quiet", "origin", "HEAD:main")
        self.origin.sha()  # origin обновлён; CLI сам делает fetch/reset
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "github-output"
            environment = {
                "EVENT_JSON": json.dumps(
                    {
                        "type": "daily_digest",
                        "title": f"daily {secret}",
                        "detail": "token=abc",
                        "url": "https://example.com/cb?token=abc123&x=1",
                    }
                ),
                "FAH_TEST_SECRET": secret,
                "GITHUB_OUTPUT": str(output),
            }
            environment_full = dict(os.environ)
            environment_full.update(environment)
            with mock.patch.dict(os.environ, environment_full, clear=True):
                code = main(
                    [
                        "append",
                        "--repo", str(clone),
                        "--store", "data/events.jsonl",
                        "--registry", str(module_dir.parent.parent / "modules.json"),
                        "--branch", "main",
                        "--attempts", "2",
                    ]
                )
            self.assertEqual(code, 0)
            self.assertIn("status=appended", output.read_text(encoding="utf-8"))
        content = self.origin.show("data/events.jsonl").decode("utf-8")
        self.assertNotIn(secret, content)
        self.assertNotIn("abc123", content)
        self.assertIn("***", content)


class CommittedLedgerOnCleanRunnerTest(unittest.TestCase):
    """Семантика #5 на чистом runner: ledger из git-коммита останавливает повтор."""

    def test_committed_ledger_prevents_redelivery_on_clean_runner(self) -> None:
        origin = GitOrigin(self)
        shared = origin.base / "shared"
        module_dir = write_module(
            shared, "probe", RECORD_SCRIPT, subscribe=("daily_digest",)
        )
        registry_path = write_registry(shared, [registry_entry("probe")])
        payload = {"type": "daily_digest", "title": "daily", "id": "clean-runner-1"}

        first = origin.clone()
        store_path = first / "data" / "events.jsonl"
        self.assertTrue(
            GitEventStore(
                first, "data/events.jsonl", branch="main", sleep=lambda _seconds: None
            ).append(payload).committed
        )
        environment = {
            "FAH_EVENT_STORE": str(store_path),
            "FAH_MODULES": str(registry_path),
        }
        with mock.patch.dict(os.environ, environment):
            delivered = EventBus().publish(payload)
        self.assertEqual(
            [(item.module, item.status) for item in delivered.modules],
            [("probe", "delivered")],
        )
        self.assertTrue(
            GitLedger(
                first, "data/events.jsonl.delivery", branch="main", sleep=lambda _seconds: None
            ).commit().committed
        )
        self.assertEqual(len((module_dir / "record.jsonl").read_text().splitlines()), 1)

        # Чистый runner: свежий clone с закоммиченными event + ledger.
        second = origin.clone()
        environment["FAH_EVENT_STORE"] = str(second / "data" / "events.jsonl")
        with mock.patch.dict(os.environ, environment):
            repeated = EventBus().publish(payload)
        self.assertFalse(repeated.append.appended)
        self.assertEqual(
            [(item.module, item.status) for item in repeated.modules],
            [("probe", "delivered")],
        )
        # Модуль не перезапускался: второй записи нет.
        self.assertEqual(len((module_dir / "record.jsonl").read_text().splitlines()), 1)


class WorkflowContractTest(unittest.TestCase):
    """Инспекция workflow: права, concurrency, отсутствие токена у send-шага."""

    def setUp(self) -> None:
        self.text = WORKFLOW.read_text(encoding="utf-8")
        self.workflow = yaml.safe_load(self.text)
        self.jobs = self.workflow["jobs"]

    def checkout(self, job: str) -> dict:
        return next(
            step
            for step in self.jobs[job]["steps"]
            if str(step.get("uses", "")).startswith("actions/checkout")
        )

    def test_write_permission_only_on_commit_jobs(self) -> None:
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertEqual(self.jobs["store"]["permissions"], {"contents": "write"})
        self.assertEqual(self.jobs["send"]["permissions"], {"contents": "read"})
        self.assertEqual(self.jobs["ledger"]["permissions"], {"contents": "write"})

    def test_concurrency_serializes_event_store_without_cancel(self) -> None:
        concurrency = self.workflow["concurrency"]
        self.assertIn("event-store", concurrency["group"])
        self.assertFalse(concurrency["cancel-in-progress"])

    def test_send_job_has_no_write_token_in_env(self) -> None:
        self.assertFalse(self.checkout("send")["with"]["persist-credentials"])
        for step in self.jobs["send"]["steps"]:
            env = step.get("env", {}) or {}
            self.assertNotIn("GH_TOKEN", env)
            self.assertNotIn("GITHUB_TOKEN", env)
            for value in env.values():
                self.assertNotIn("secrets.GITHUB_TOKEN", str(value))
                self.assertNotIn("github.token", str(value))

    def test_commit_steps_are_bounded_and_never_force(self) -> None:
        self.assertNotIn("--force", self.text)
        self.assertNotIn("force-with-lease", self.text)
        for job in ("store", "ledger"):
            run = "\n".join(str(step.get("run", "")) for step in self.jobs[job]["steps"])
            self.assertIn("fah_connection.durable_store", run)
            self.assertIn("--attempts", run)
            self.assertNotIn("|| true", run)

    def test_jobs_order_store_before_send_before_ledger(self) -> None:
        self.assertEqual(self.jobs["send"]["needs"], "store")
        self.assertEqual(self.jobs["ledger"]["needs"], ["store", "send"])


if __name__ == "__main__":
    unittest.main()
