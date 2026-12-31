"""Durable event-store (issue fah-core#299): persist→reload, гонка push, fail-closed.

Тесты работают на локальном bare-репозитории (origin) без сети и без GitHub:
клоны конкурируют за один origin, push-конфликт воспроизводится детерминированно
через hook перед первым push.
"""
from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

import yaml

from fah_connection.durable_store import (
    DurableStoreError,
    GitEventStore,
    GitLedger,
    MAX_EVENT_BYTES,
    MAX_LEDGER_BYTES,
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

    def test_oversized_local_ledger_is_rejected_fail_closed(self) -> None:
        clone = self.origin.clone()
        head = self.origin.sha()
        target = clone / self.LEDGER / self.name
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("wb") as handle:
            handle.write(b'{"identity": ["id", "e"], "received_by": {}}')
            handle.truncate(MAX_LEDGER_BYTES + 1)
        with self.assertRaises(DurableStoreError) as caught:
            self.ledger(clone).commit()
        self.assertIn("larger than", str(caught.exception))
        self.assertEqual(self.origin.sha(), head)

    def test_symlink_local_ledger_is_rejected_and_not_followed(self) -> None:
        clone = self.origin.clone()
        target = clone / self.LEDGER / self.name
        target.parent.mkdir(parents=True, exist_ok=True)
        victim = clone / "victim.txt"
        victim.write_text("untouched\n", encoding="utf-8")
        os.symlink(victim, target)
        with self.assertRaises(DurableStoreError) as caught:
            self.ledger(clone).commit()
        self.assertIn("symlink", str(caught.exception))
        self.assertEqual(victim.read_text(encoding="utf-8"), "untouched\n")

    def test_ledger_file_limited_at_exact_limit_and_one_over(self) -> None:
        from fah_connection.durable_store import _read_ledger_file_limited

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / self.name
            prefix = '{"identity": ["id", "e"], "received_by": {"m": "delivered", "pad": "'
            suffix = '"}}'
            pad = MAX_LEDGER_BYTES - len(prefix) - len(suffix)
            exact = (prefix + "p" * pad + suffix).encode("utf-8")
            self.assertEqual(len(exact), MAX_LEDGER_BYTES)
            path.write_bytes(exact)
            self.assertEqual(
                _read_ledger_file_limited(path, self.name, "local"), exact
            )
            # Тот же байтовый ввод парсится идентично merge_ledger.
            merged = json.loads(merge_ledger(exact, exact, self.name))
            self.assertEqual(merged["identity"], ["id", "e"])
            self.assertEqual(merged["received_by"]["m"], "delivered")
            path.write_bytes(exact + b" ")
            with self.assertRaises(DurableStoreError) as caught:
                _read_ledger_file_limited(path, self.name, "local")
            self.assertIn("larger than", str(caught.exception))

    def test_direct_merge_ledger_oversized_is_rejected(self) -> None:
        with self.assertRaises(DurableStoreError) as caught:
            merge_ledger(None, b" " * (MAX_LEDGER_BYTES + 1), self.name)
        self.assertIn("larger than", str(caught.exception))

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


class BoundedEventReadTest(unittest.TestCase):
    """Находки №3+№4: чтение события в durable CLI ограничено и не блокируется.

    stdin ('-') и файл-ветка --event читаются с лимитом MAX_EVENT_BYTES
    (1 MiB, как bus-эталон); файл — через os.open(O_NONBLOCK) + fstat +
    S_ISREG, FIFO/устройство отвергаются до чтения. Отказ = fail-closed:
    «event rejected: …» без эха содержимого, status=invalid, exit 0.
    """

    def append_via_cli(
        self, *extra: str, stdin_text: str | None = None
    ) -> tuple[int, str, str, str]:
        import io
        from contextlib import redirect_stderr, redirect_stdout

        from fah_connection.durable_store import main

        stdout, stderr = io.StringIO(), io.StringIO()
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "github-output"
            environment = {"GITHUB_OUTPUT": str(output)}
            with mock.patch.dict(os.environ, environment), \
                    redirect_stdout(stdout), redirect_stderr(stderr):
                if stdin_text is None:
                    code = main(["append", "--repo", temp, *extra])
                else:
                    real_stdin = sys.stdin
                    sys.stdin = io.TextIOWrapper(io.BytesIO(stdin_text.encode("utf-8")))
                    try:
                        code = main(["append", "--repo", temp, *extra])
                    finally:
                        sys.stdin = real_stdin
            return code, stdout.getvalue(), stderr.getvalue(), output.read_text(encoding="utf-8")

    def test_oversized_stdin_is_rejected_without_echo(self) -> None:
        payload = '{"type": "daily_digest", "title": "' + "x" * (2 * 1024 * 1024) + '"}'
        code, _, stderr, outputs = self.append_via_cli("--event", "-", stdin_text=payload)
        self.assertEqual(code, 0)
        self.assertIn("status=invalid", outputs)
        self.assertIn("larger than", stderr)
        # Содержимое входа не эхоится в сообщение об ошибке.
        self.assertNotIn("x" * 1024, stderr)

    def test_oversized_file_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            event = Path(temp) / "event.json"
            with event.open("wb") as handle:
                handle.truncate(MAX_EVENT_BYTES + 1)
            code, _, stderr, outputs = self.append_via_cli("--event", str(event))
        self.assertEqual(code, 0)
        self.assertIn("status=invalid", outputs)
        self.assertIn("larger than", stderr)

    def test_valid_event_file_passes_byte_for_byte(self) -> None:
        event = {"type": "daily_digest", "title": "t" * 4096}
        raw = json.dumps(event, ensure_ascii=False)
        self.assertLess(len(raw.encode("utf-8")), MAX_EVENT_BYTES)
        # Границы лимита: ровно MAX_EVENT_BYTES проходит, MAX+1 — отказ.
        prefix, suffix = '{"type": "daily_digest", "title": "', '"}'
        filler = prefix + "f" * (MAX_EVENT_BYTES - len(prefix) - len(suffix)) + suffix
        self.assertEqual(len(filler.encode("utf-8")), MAX_EVENT_BYTES)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "event.json"
            path.write_text(raw + "\n", encoding="utf-8")
            # Читается ровно то, что в файле (strip делает уже CLI, не чтение).
            from fah_connection.durable_store import _read_event_source

            self.assertEqual(_read_event_source(str(path)).strip(), raw)
            path.write_text(filler, encoding="utf-8")
            self.assertEqual(_read_event_source(str(path)).strip(), filler)
            path.write_text(filler + "!", encoding="utf-8")
            with self.assertRaises(DurableStoreError) as caught:
                _read_event_source(str(path))
            self.assertIn("larger than", str(caught.exception))

    @unittest.skipUnless(hasattr(os, "mkfifo"), "mkfifo is POSIX-only")
    def test_fifo_event_file_is_rejected_without_blocking(self) -> None:
        # read() на FIFO висит навсегда: чтение обязано отказать, а не встать.
        with tempfile.TemporaryDirectory() as temp:
            fifo = Path(temp) / "event.fifo"
            os.mkfifo(fifo)
            outcome: list[BaseException] = []

            def read() -> None:
                from fah_connection.durable_store import _read_event_source

                try:
                    _read_event_source(str(fifo))
                except BaseException as exc:  # noqa: BLE001 - фиксируем любой исход
                    outcome.append(exc)

            thread = threading.Thread(target=read, daemon=True)
            thread.start()
            thread.join(5)
            self.assertFalse(thread.is_alive(), "_read_event_source blocked on a FIFO")
            self.assertEqual(len(outcome), 1)
            self.assertIsInstance(outcome[0], DurableStoreError)
            self.assertIn("not a file", str(outcome[0]))

    @unittest.skipUnless(os.path.exists("/dev/zero"), "/dev/zero is POSIX-only")
    def test_device_event_file_is_rejected(self) -> None:
        # /dev/zero бесконечен: без S_ISREG-гейта read() съедал бы всю память.
        from fah_connection.durable_store import _read_event_source

        with self.assertRaises(DurableStoreError) as caught:
            _read_event_source("/dev/zero")
        self.assertIn("not a file", str(caught.exception))

    @unittest.skipUnless(hasattr(os, "mkfifo"), "mkfifo is POSIX-only")
    def test_read_event_file_limited_rejects_fifo_directly(self) -> None:
        # Прямой вызов минует probe is_file() в _read_event_source, поэтому
        # O_NONBLOCK здесь — единственный гард от блокировки на FIFO:
        # мутант без O_NONBLOCK виснет в os.open(FIFO, O_RDONLY) до писателя,
        # поток не завершится за 5 с и тест упадёт.
        from fah_connection.durable_store import _read_event_file_limited

        with tempfile.TemporaryDirectory() as temp:
            fifo = Path(temp) / "event.fifo"
            os.mkfifo(fifo)
            outcome: list[BaseException] = []

            def read() -> None:
                try:
                    _read_event_file_limited(fifo)
                except BaseException as exc:  # noqa: BLE001 - фиксируем любой исход
                    outcome.append(exc)

            thread = threading.Thread(target=read, daemon=True)
            thread.start()
            thread.join(5)
            try:
                self.assertFalse(
                    thread.is_alive(),
                    "_read_event_file_limited blocked on a FIFO (O_NONBLOCK missing)",
                )
            finally:
                if thread.is_alive():
                    # Разблокировать зависший os.open(O_RDONLY) писателем,
                    # чтобы поток завершился до удаления tempdir.
                    try:
                        release = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
                    except OSError:
                        pass
                    else:
                        os.close(release)
                    thread.join(1)
            self.assertEqual(len(outcome), 1)
            self.assertIsInstance(outcome[0], DurableStoreError)
            self.assertIn("not a file", str(outcome[0]))

    @unittest.skipUnless(os.path.exists("/dev/zero"), "/dev/zero is POSIX-only")
    def test_read_event_file_limited_rejects_char_device_directly(self) -> None:
        # Прямой вызов на не-REG: мутант без S_ISREG-отказа читает /dev/zero
        # до лимита (MAX+1 нулей) и падает с «larger than» вместо «not a file».
        from fah_connection.durable_store import _read_event_file_limited

        with self.assertRaises(DurableStoreError) as caught:
            _read_event_file_limited(Path("/dev/zero"))
        self.assertIn("not a file", str(caught.exception))
        self.assertNotIn("larger than", str(caught.exception))

    def test_read_event_file_limited_rejects_directory_directly(self) -> None:
        # Каталог — тоже не-REG: без S_ISREG-отказа получим OSError EISDIR
        # из чтения, а не явный DurableStoreError «not a file».
        from fah_connection.durable_store import _read_event_file_limited

        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaises(DurableStoreError) as caught:
                _read_event_file_limited(Path(temp))
            self.assertIn("not a file", str(caught.exception))

    def test_read_event_file_limited_reads_regular_file_bounded(self) -> None:
        # Обычный файл читается как есть, а превышение лимита отвергается.
        from fah_connection.durable_store import _read_event_file_limited

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "event.json"
            payload = '{"type": "daily_digest"}'
            path.write_text(payload, encoding="utf-8")
            self.assertEqual(_read_event_file_limited(path), payload)
            path.write_bytes(b"x" * MAX_EVENT_BYTES)
            self.assertEqual(len(_read_event_file_limited(path)), MAX_EVENT_BYTES)
            path.write_bytes(b"x" * (MAX_EVENT_BYTES + 1))
            with self.assertRaises(DurableStoreError) as caught:
                _read_event_file_limited(path)
            self.assertIn("larger than", str(caught.exception))

    def test_valid_stdin_passes_byte_for_byte(self) -> None:
        # Нет git-repo в temp: append упадёт уже ПОСЛЕ чтения входа (status=failed,
        # rc 1). Важно здесь то, что JSON не отвергнут на этапе чтения входа.
        from fah_connection.durable_store import _read_stdin_limited

        raw = json.dumps({"type": "daily_digest", "title": "stdin", "id": "stdin-1"})
        code, _, stderr, outputs = self.append_via_cli("--event", "-", stdin_text=raw)
        self.assertEqual(code, 1)
        self.assertIn("status=failed", outputs)
        self.assertNotIn("larger than", stderr)
        self.assertNotIn("event rejected", stderr)
        # Чистая функция: содержимое stdin проходит байт-в-байт (через monkeypatch
        # stdin на буфер с raw и чтение ограниченной функцией).
        real_stdin = sys.stdin
        sys.stdin = io.TextIOWrapper(io.BytesIO(raw.encode("utf-8")))
        try:
            self.assertEqual(_read_stdin_limited(), raw)
        finally:
            sys.stdin = real_stdin

    def test_stdin_exact_limit_passes_and_one_over_fails(self) -> None:
        from fah_connection.durable_store import _read_stdin_limited

        prefix, suffix = '{"type": "daily_digest", "title": "', '"}'
        filler = prefix + "f" * (MAX_EVENT_BYTES - len(prefix) - len(suffix)) + suffix
        self.assertEqual(len(filler.encode("utf-8")), MAX_EVENT_BYTES)
        self.assertEqual(self._read_stdin(filler), filler)
        with self.assertRaises(DurableStoreError) as caught:
            self._read_stdin(filler + "!")
        self.assertIn("larger than", str(caught.exception))

    @staticmethod
    def _read_stdin(text: str) -> str:
        from fah_connection.durable_store import _read_stdin_limited

        real_stdin = sys.stdin
        sys.stdin = io.TextIOWrapper(io.BytesIO(text.encode("utf-8")))
        try:
            return _read_stdin_limited()
        finally:
            sys.stdin = real_stdin

    def test_stdin_open_write_end_returns_after_bounded_read(self) -> None:
        # Мутант-гейт read(MAX+1) → read(): на конечном входе (BytesIO) безлимитное
        # read() неотличимо — len(raw) > MAX всё равно даёт отказ. На потоке с
        # ОТКРЫТЫМ write-end реальный код обязан вернуться, прочитав ≤ MAX+1 байт;
        # мутант же вечно блокируется в read() в ожидании EOF, которого писатель
        # не создаёт (OOC на реальном stdin / OOM).
        from fah_connection.durable_store import _read_stdin_limited

        read_fd, write_fd = os.pipe()
        stopped = threading.Event()
        sizes: list[int] = []
        outcome: list[BaseException] = []

        def feed() -> None:
            # Пишет больше лимита и ЖДЁТ: write-end НЕ закрывается, stdin «бесконечен».
            try:
                total = MAX_EVENT_BYTES + 4096
                sent = 0
                while sent < total:
                    sent += os.write(write_fd, b"x" * min(65536, total - sent))
            except OSError:
                pass  # читатель закрыл свой конец: писать больше некуда
            finally:
                stopped.wait(10)

        class ReadSpy:
            """Обёртка buffer: фиксирует каждый ЗАПРОШЕННЫЙ размер read()."""

            def __init__(self, inner: io.BufferedIOBase) -> None:
                self._inner = inner

            def read(self, size: int = -1, /) -> bytes:
                sizes.append(size)
                return self._inner.read(size)

            def __getattr__(self, name: str) -> object:
                return getattr(self._inner, name)

        def bounded() -> None:
            try:
                _read_stdin_limited()
            except BaseException as exc:  # noqa: BLE001 - фиксируем любой исход
                outcome.append(exc)

        feeder = threading.Thread(target=feed, daemon=True)
        reader = threading.Thread(target=bounded, daemon=True)
        real_stdin = sys.stdin
        wrapper: io.TextIOWrapper | None = None
        try:
            feeder.start()
            wrapper = io.TextIOWrapper(
                ReadSpy(io.BufferedReader(io.FileIO(read_fd, closefd=False))),
                encoding="utf-8",
            )
            sys.stdin = wrapper
            reader.start()
            reader.join(5)
            self.assertFalse(
                reader.is_alive(),
                "_read_stdin_limited blocked on stdin with an open write-end",
            )
            self.assertEqual(len(outcome), 1)
            # Вход длиннее лимита: ограниченное чтение вернулось и отказало…
            self.assertIsInstance(outcome[0], DurableStoreError)
            self.assertIn("larger than", str(outcome[0]))
            # …запросив не больше лимита: каждая заявка read() ≤ MAX+1
            # (мутант read() без размера даёт size=-1 и вечно ждёт EOF).
            self.assertTrue(sizes)
            self.assertLessEqual(max(sizes), MAX_EVENT_BYTES + 1)
            self.assertGreater(max(sizes), 0)
        finally:
            stopped.set()
            sys.stdin = real_stdin
            try:
                reader.join(0.5)
            finally:
                os.close(read_fd)
                os.close(write_fd)
            feeder.join(1)

    def test_inline_json_still_works(self) -> None:
        from fah_connection.durable_store import _read_event_source

        inline = '{"type": "daily_digest", "title": "inline"}'
        self.assertEqual(_read_event_source(inline), inline)
        self.assertEqual(_read_event_source(None), os.environ.get("EVENT_JSON", ""))

    def test_missing_file_fails_closed_without_traceback(self) -> None:
        code, _, stderr, outputs = self.append_via_cli("--event", "/nonexistent/event.json")
        self.assertEqual(code, 0)
        self.assertIn("status=invalid", outputs)
        self.assertIn("event file not found", stderr)
        self.assertNotIn("Traceback", stderr)


class DurableHygieneTest(unittest.TestCase):
    """Находки №7+№10 аудита fah-connection: _emit_outputs и ledger-имя."""

    VALID_NAME = "a" * 64 + ".json"
    LEDGER = "data/events.jsonl.delivery"

    def _incoming(self) -> bytes:
        body = json.dumps(
            {"identity": ["id", "event-1"], "received_by": {"telegram": "delivered"}}
        )
        return (body + "\n").encode("utf-8")

    def test_emit_outputs_closes_handle_and_writes_lines(self) -> None:
        from fah_connection.durable_store import _emit_outputs

        opened: list[tuple] = []
        written: list[str] = []

        class FakeHandle:
            def __init__(self) -> None:
                self.closed = False

            def __enter__(self) -> "FakeHandle":
                return self

            def __exit__(self, *exc: object) -> None:
                self.closed = True

            def write(self, text: str) -> int:
                written.append(text)
                return len(text)

        handle = FakeHandle()

        def fake_open(*args: object, **kwargs: object) -> FakeHandle:
            opened.append((args, kwargs))
            return handle

        with tempfile.TemporaryDirectory() as temp:
            target = str(Path(temp) / "github-output")
            with mock.patch.dict(os.environ, {"GITHUB_OUTPUT": target}), \
                    mock.patch("builtins.open", new=fake_open):
                _emit_outputs({"status": "appended", "attempts": 1, "sha": "abc"})
        self.assertEqual(opened[0][0][0], target)
        self.assertEqual(opened[0][0][1:], ("a",))
        self.assertEqual(opened[0][1], {"encoding": "utf-8"})
        self.assertEqual(
            written, ["status=appended\n", "attempts=1\n", "sha=abc\n"]
        )
        self.assertTrue(handle.closed, "file handle was not closed via with")

    def test_emit_outputs_open_oserror_is_sanitized_durable_error(self) -> None:
        from fah_connection.durable_store import _emit_outputs

        leaked_url = "https://user:topsecret@example.com/output"
        with mock.patch.dict(os.environ, {"GITHUB_OUTPUT": "/tmp/out"}), \
                mock.patch(
                    "builtins.open",
                    side_effect=OSError(f"cannot open {leaked_url}"),
                ):
            with self.assertRaises(DurableStoreError) as caught:
                _emit_outputs({"status": "appended"})
        message = str(caught.exception)
        self.assertIn("cannot write GitHub Actions outputs", message)
        self.assertNotIn("topsecret", message)
        self.assertIn("https://***@example.com/output", message)
        self.assertNotIn("Traceback", message)

    def test_emit_outputs_write_oserror_closes_handle(self) -> None:
        from fah_connection.durable_store import _emit_outputs

        closed = {"value": False}

        class FailingHandle:
            def __enter__(self) -> "FailingHandle":
                return self

            def __exit__(self, *exc: object) -> None:
                closed["value"] = True

            def write(self, text: str) -> int:
                raise OSError("disk full")

        with tempfile.TemporaryDirectory() as temp:
            target = str(Path(temp) / "github-output")
            with mock.patch.dict(os.environ, {"GITHUB_OUTPUT": target}), \
                    mock.patch("builtins.open", return_value=FailingHandle()):
                with self.assertRaises(DurableStoreError) as caught:
                    _emit_outputs({"status": "appended"})
        self.assertIn("cannot write GitHub Actions outputs", str(caught.exception))
        self.assertIn("disk full", str(caught.exception))
        self.assertTrue(closed["value"], "file handle was not closed on write error")

    def test_cli_emit_outputs_oserror_has_no_traceback_and_exits_one(self) -> None:
        from contextlib import redirect_stderr, redirect_stdout

        from fah_connection.durable_store import main

        with tempfile.TemporaryDirectory() as temp:
            stderr = io.StringIO()
            stdout = io.StringIO()
            # Каталог вместо файла: open(target, "a") даёт IsADirectoryError.
            with mock.patch.dict(
                os.environ,
                {"EVENT_JSON": "not json", "GITHUB_OUTPUT": temp},
            ), redirect_stdout(stdout), redirect_stderr(stderr):
                code = main(["append", "--repo", temp])
            text = stderr.getvalue()
        self.assertEqual(code, 1)
        self.assertIn("event-store failed: cannot write GitHub Actions outputs", text)
        self.assertNotIn("Traceback", text)

    def test_merge_ledger_rejects_traversal_and_weird_names(self) -> None:
        incoming = self._incoming()
        for name in (
            "../evil",
            "../evil.json",
            "a/b",
            "a/b.json",
            "x..y",
            "x..y.json",
            "/etc/passwd",
            "short.json",
            "A" * 64 + ".json",
            "a" * 64 + ".json.bak",
        ):
            with self.subTest(name=name):
                with self.assertRaises(DurableStoreError) as caught:
                    merge_ledger(None, incoming, name)
                self.assertIn("invalid delivery ledger name", str(caught.exception))

    def test_merge_ledger_accepts_valid_sha256_name(self) -> None:
        merged = json.loads(merge_ledger(None, self._incoming(), self.VALID_NAME))
        self.assertEqual(merged["received_by"], {"telegram": "delivered"})

    def test_ledger_rejects_invalid_filename_fail_closed(self) -> None:
        origin = GitOrigin(self)
        clone = origin.clone()
        head = origin.sha()
        ledger_dir = clone / self.LEDGER
        ledger_dir.mkdir(parents=True, exist_ok=True)
        target = ledger_dir / "x..y.json"
        target.write_text(self._incoming().decode("utf-8"), encoding="utf-8")
        with self.assertRaises(DurableStoreError) as caught:
            GitLedger(
                clone,
                self.LEDGER,
                branch="main",
                attempts=2,
                sleep=lambda _seconds: None,
            ).commit()
        self.assertIn("invalid delivery ledger name", str(caught.exception))
        self.assertEqual(origin.sha(), head)

    def test_ledger_invalid_name_even_empty_is_fail_closed_not_unlinked(self) -> None:
        # Пустой файл с чужим именем раньше удалялся до валидации (unlink до
        # _validate_ledger_name) и коммит молча становился noop. Теперь имя
        # проверяется первым: DurableStoreError, файл на месте, origin не тронут.
        from fah_connection.durable_store import _validate_ledger_name

        for name in (
            "x..y.json",
            "short.json",
            "A" * 64 + ".json",
            "a" * 63 + ".json",
            "a" * 65 + ".json",
            "a b.json",
        ):
            with self.subTest(name=name):
                with self.assertRaises(DurableStoreError) as caught:
                    _validate_ledger_name(name)
                self.assertIn(
                    "invalid delivery ledger name", str(caught.exception)
                )
        self.assertEqual(_validate_ledger_name(self.VALID_NAME), self.VALID_NAME)

        origin = GitOrigin(self)
        clone = origin.clone()
        head = origin.sha()
        ledger_dir = clone / self.LEDGER
        ledger_dir.mkdir(parents=True, exist_ok=True)
        # Имена, попадающие в glob("*.json"), но не проходящие ^[0-9a-f]{64}\.json$.
        invalid = [
            "x..y.json",
            "short.json",
            "A" * 64 + ".json",
            "a" * 63 + ".json",
            "a" * 65 + ".json",
            "a b.json",
        ]
        for name in invalid:
            with self.subTest(name=name):
                target = ledger_dir / name
                target.write_bytes(b"")
                with self.assertRaises(DurableStoreError) as caught:
                    GitLedger(
                        clone,
                        self.LEDGER,
                        branch="main",
                        attempts=2,
                        sleep=lambda _seconds: None,
                    ).commit()
                self.assertIn(
                    "invalid delivery ledger name", str(caught.exception)
                )
                self.assertTrue(
                    target.exists(),
                    f"invalid empty ledger {name!r} must not be unlinked",
                )
                target.unlink()
        self.assertEqual(origin.sha(), head)

    def test_ledger_valid_name_empty_still_cleaned_and_nonempty_passes(self) -> None:
        origin = GitOrigin(self)
        clone = origin.clone()
        ledger_dir = clone / self.LEDGER
        ledger_dir.mkdir(parents=True, exist_ok=True)
        empty = ledger_dir / self.VALID_NAME
        empty.write_bytes(b"")
        record = GitLedger(
            clone, self.LEDGER, branch="main", sleep=lambda _seconds: None
        )
        self.assertEqual(record._local_records(), {})
        self.assertFalse(empty.exists(), "valid empty bus ledger must be cleaned")
        empty.write_bytes(self._incoming())
        local = record._local_records()
        self.assertEqual(list(local), [self.VALID_NAME])
        self.assertEqual(local[self.VALID_NAME], self._incoming())

    def test_ledger_valid_remote_name_is_read_and_merged(self) -> None:
        origin = GitOrigin(self)
        remote = origin.clone()
        target = remote / self.LEDGER / self.VALID_NAME
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            json.dumps(
                {
                    "identity": ["id", "event-1"],
                    "received_by": {"telegram": "delivered"},
                }
            )
            + "\n",
            encoding="utf-8",
        )
        _git(remote, "add", ".")
        _git(
            remote,
            "-c", "user.name=test", "-c", "user.email=test@example.com",
            "commit", "--quiet", "-m", "remote ledger",
        )
        _git(remote, "push", "--quiet", "origin", "HEAD:main")
        # Локально другой доставленный модуль: merge читает валидный ledger с ветки.
        local = origin.clone()
        target_local = local / self.LEDGER / self.VALID_NAME
        target_local.parent.mkdir(parents=True, exist_ok=True)
        target_local.write_text(
            json.dumps(
                {
                    "identity": ["id", "event-1"],
                    "received_by": {"hello-export": "delivered"},
                }
            )
            + "\n",
            encoding="utf-8",
        )
        result = GitLedger(
            local,
            self.LEDGER,
            branch="main",
            attempts=2,
            sleep=lambda _seconds: None,
        ).commit()
        self.assertTrue(result.committed)
        stored = json.loads(origin.show(f"{self.LEDGER}/{self.VALID_NAME}"))
        self.assertEqual(
            stored["received_by"],
            {"telegram": "delivered", "hello-export": "delivered"},
        )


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
