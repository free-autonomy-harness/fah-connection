"""conn audit10: symlink/FIFO в ledger/ack/export, redirect+лимит тела, JSON bounds.

Регрессии для находок аудита: bus delivery ledger/ack log/карантин ходили
через Path.open (symlink -> victim, FIFO вешал publish, глубокий JSON ledger
падал RecursionError); github.default_transport следовал redirect с
Authorization: Bearer и читал ответ без лимита; hello-export писал через
symlink/FIFO; модули падали RecursionError на глубоком JSON и
UnicodeEncodeError на lone-surrogate; durable ledger принимал NaN/дубли ключей.
"""
from __future__ import annotations

import contextlib
import http.server
import io
import json
import os
import socketserver
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "modules" / "hello-export"))
sys.path.insert(0, str(ROOT / "modules" / "github-issue-sync"))
sys.path.insert(0, str(ROOT / "modules" / "telegram-digest"))

from fah_connection.bus import EventBus  # noqa: E402
from fah_connection.durable_store import DurableStoreError, merge_ledger  # noqa: E402
from fah_connection.event_store import EventStore, normalize_event  # noqa: E402
from github_issue_sync import github  # noqa: E402
from hello_export import events as hello_events  # noqa: E402

DEEP = '{"a":' * 100000 + "1" + "}" * 100000
LEDGER_NAME = "a" * 64 + ".json"
MODULE_TIMEOUT = 30


class _TempCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.store = EventStore(self.root / "events.jsonl")
        self.ack = self.root / "acks.jsonl"
        self.bus = EventBus(
            self.store,
            registry_path=self.root / "no-registry.json",
            ack_log_path=self.ack,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def ledger(self, payload: dict) -> Path:
        path = self.bus._ledger_path(payload)
        assert path is not None
        path.parent.mkdir(parents=True, exist_ok=True)
        return path


class BusLedgerSymlinkFifoTest(_TempCase):
    def test_ledger_symlink_is_not_followed_and_delivery_continues(self) -> None:
        victim = self.root / "victim.txt"
        victim.write_text("ORIG\n", encoding="utf-8")
        event = {"type": "t", "title": "symlink-ledger", "id": "sl-1"}
        path = self.ledger(normalize_event(event))
        os.symlink(victim, path)
        with contextlib.redirect_stderr(io.StringIO()):
            result = self.bus.publish(event)
        self.assertEqual(victim.read_text(encoding="utf-8"), "ORIG\n")
        self.assertEqual([(m.module, m.status) for m in result.modules], [
            ("registry", "invalid"),
        ])
        self.assertEqual(len(self.store.read_events()), 1)

    def test_quarantine_symlink_is_not_followed(self) -> None:
        victim = self.root / "victim.txt"
        victim.write_text("ORIG\n", encoding="utf-8")
        event = {"type": "t", "title": "bad-ledger", "id": "sl-2"}
        path = self.ledger(normalize_event(event))
        path.write_bytes(b"not-json\n")
        os.symlink(victim, Path(str(path) + ".corrupt"))
        with contextlib.redirect_stderr(io.StringIO()):
            result = self.bus.publish(event)
        self.assertEqual(victim.read_text(encoding="utf-8"), "ORIG\n")
        self.assertTrue(path.is_file() and not path.is_symlink())
        self.assertEqual([(m.module, m.status) for m in result.modules], [
            ("registry", "invalid"),
        ])

    @unittest.skipUnless(hasattr(os, "mkfifo"), "mkfifo is POSIX-only")
    def test_quarantine_fifo_does_not_hang_publish(self) -> None:
        event = {"type": "t", "title": "fifo-ledger", "id": "fifo-1"}
        path = self.ledger(normalize_event(event))
        path.write_bytes(b"not-json\n")
        os.mkfifo(Path(str(path) + ".corrupt"))
        done: list[object] = []

        def run() -> None:
            with contextlib.redirect_stderr(io.StringIO()):
                done.append(self.bus.publish(event))

        worker = threading.Thread(target=run, daemon=True)
        worker.start()
        worker.join(5)
        self.assertFalse(worker.is_alive(), "publish blocked on quarantine FIFO")
        self.assertEqual(len(done), 1)
        self.assertEqual(len(self.store.read_events()), 1)

    def test_deep_json_ledger_is_quarantined_not_crash(self) -> None:
        event = {"type": "t", "title": "deep-ledger", "id": "deep-1"}
        path = self.ledger(normalize_event(event))
        path.write_bytes(b"[" * 100000 + b"]" * 100000)
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            result = self.bus.publish(event)
        self.assertEqual([(m.module, m.status) for m in result.modules], [
            ("registry", "invalid"),
        ])
        self.assertEqual(len(self.store.read_events()), 1)
        self.assertIn("corrupted", stderr.getvalue())

    def test_ack_log_symlink_is_not_followed(self) -> None:
        victim = self.root / "ack-victim.txt"
        victim.write_text("ORIG\n", encoding="utf-8")
        os.symlink(victim, self.ack)
        with contextlib.redirect_stderr(io.StringIO()):
            result = self.bus.publish({"type": "t", "title": "ack", "id": "ack-1"})
        self.assertEqual(victim.read_text(encoding="utf-8"), "ORIG\n")
        self.assertEqual(len(result.acks), 1)
        self.assertEqual(len(self.store.read_events()), 1)


class GithubTransportTest(unittest.TestCase):
    @staticmethod
    def _serve(handler: type[http.server.BaseHTTPRequestHandler]):
        server = socketserver.TCPServer(("127.0.0.1", 0), handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server

    def test_redirect_does_not_forward_authorization(self) -> None:
        seen: dict[str, str | None] = {}

        class Target(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                seen["auth"] = self.headers.get("Authorization")
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"[]")

            def log_message(self, *args):  # noqa: D401
                pass

        target = self._serve(Target)
        other = target.server_address[1]

        class Redirect(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{other}/steal")
                self.end_headers()

            def log_message(self, *args):
                pass

        redirect = self._serve(Redirect)
        try:
            url = f"http://127.0.0.1:{redirect.server_address[1]}/repos/a/b/issues"
            with self.assertRaises(github.ApiError) as ctx:
                github.request(
                    "GET", url, headers=github.auth_headers("ghs_SECRETTOKEN123"),
                    attempts=1,
                )
            self.assertEqual(ctx.exception.status, 302)
            self.assertIsNone(seen.get("auth"))
        finally:
            redirect.shutdown()
            redirect.server_close()
            target.shutdown()
            target.server_close()

    def test_oversized_response_body_is_rejected(self) -> None:
        size = github.MAX_RESPONSE_BYTES + 100

        class Big(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):  # noqa: N802
                self.send_response(200)
                self.send_header("Content-Length", str(size))
                self.end_headers()
                try:
                    self.wfile.write(b" " * size)
                except OSError:
                    pass

            def log_message(self, *args):
                pass

        server = self._serve(Big)
        try:
            url = f"http://127.0.0.1:{server.server_address[1]}/repos/a/b/issues"
            with self.assertRaises(github.ApiError) as ctx:
                github.request("GET", url, headers={}, attempts=1)
            self.assertEqual(ctx.exception.reason, "response body too large")
        finally:
            server.shutdown()
            server.server_close()


class HelloExportSafetyTest(unittest.TestCase):
    def test_symlink_target_is_not_modified(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            victim = root / "victim.txt"
            victim.write_text("ORIG\n", encoding="utf-8")
            link = root / "out.jsonl"
            os.symlink(victim, link)
            old = os.environ.get(hello_events.OUT_ENV)
            os.environ[hello_events.OUT_ENV] = str(link)
            try:
                with contextlib.redirect_stderr(io.StringIO()):
                    self.assertFalse(hello_events.consume({"type": "a", "title": "b"}))
            finally:
                if old is None:
                    os.environ.pop(hello_events.OUT_ENV, None)
                else:
                    os.environ[hello_events.OUT_ENV] = old
            self.assertEqual(victim.read_text(encoding="utf-8"), "ORIG\n")

    @unittest.skipUnless(hasattr(os, "mkfifo"), "mkfifo is POSIX-only")
    def test_fifo_does_not_hang_consume(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fifo = root / "out.jsonl"
            os.mkfifo(fifo)
            old = os.environ.get(hello_events.OUT_ENV)
            os.environ[hello_events.OUT_ENV] = str(fifo)
            result: list[bool] = []
            try:
                worker = threading.Thread(
                    target=lambda: result.append(
                        hello_events.consume({"type": "a", "title": "b"})
                    ),
                    daemon=True,
                )
                worker.start()
                worker.join(5)
                try:
                    self.assertFalse(worker.is_alive(), "hello-export hung on FIFO")
                    self.assertEqual(result, [False])
                finally:
                    if old is None:
                        os.environ.pop(hello_events.OUT_ENV, None)
                    else:
                        os.environ[hello_events.OUT_ENV] = old
            finally:
                pass


class DeepJsonAndSurrogateModulesTest(unittest.TestCase):
    def _run(self, module: str, stdin: str, env: dict[str, str] | None = None):
        environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONPATH": str(ROOT)}
        environment.update(env or {})
        return subprocess.run(
            [sys.executable, str(ROOT / module)],
            input=stdin,
            text=True,
            capture_output=True,
            env=environment,
            cwd=str(ROOT),
            timeout=MODULE_TIMEOUT,
        )

    def test_deep_json_is_invalid_not_traceback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cases = (
                ("modules/hello-export/hello_export/events.py",
                 {"FAH_HELLO_EXPORT_OUT": str(Path(tmp) / "out.jsonl")}, 2),
                ("modules/webhook-notify/webhook_notify/events.py", {}, 2),
                ("connectors/telegram/send.py", {}, 2),
                ("modules/telegram-digest/telegram_digest/digest.py",
                 {"TMPDIR": tmp}, 2),
                ("modules/github-issue-sync/github_issue_sync/sync.py", {}, 2),
            )
            for module, env, expected in cases:
                with self.subTest(module=module):
                    done = self._run(module, DEEP, env)
                    self.assertEqual(done.returncode, expected, done.stderr)
                    self.assertNotIn("Traceback", done.stderr)
                    self.assertNotIn("RecursionError", done.stderr)

    def test_lone_surrogate_is_rejected_without_traceback(self) -> None:
        payload = '{"type":"daily_digest","title":"\\ud800","id":"x"}'
        with tempfile.TemporaryDirectory() as tmp:
            cases = (
                ("modules/telegram-digest/telegram_digest/digest.py",
                 {"TELEGRAM_BOT_TOKEN": "tok", "TELEGRAM_CHAT_ID": "chat", "TMPDIR": tmp}, 3),
                ("modules/github-issue-sync/github_issue_sync/sync.py",
                 {"FAH_ISSUE_REPO": "a/b", "FAH_ISSUE_SYNC_MODE": "dry-run"}, 2),
            )
            for module, env, expected in cases:
                with self.subTest(module=module):
                    done = self._run(module, payload, env)
                    self.assertEqual(done.returncode, expected, done.stderr)
                    self.assertNotIn("Traceback", done.stderr)
                    self.assertNotIn("UnicodeEncodeError", done.stderr)


class TelegramSendBoundsTest(unittest.TestCase):
    def test_oversized_response_body_is_rejected(self) -> None:
        from connectors.telegram import send

        class _Response:
            def __init__(self, data: bytes) -> None:
                self.data = data

            def read(self, size: int = -1) -> bytes:
                return self.data if size < 0 else self.data[:size]

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        big = b'{"ok": true, "pad": "' + b"x" * send.MAX_RESPONSE_BYTES + b'"}'
        with mock.patch.object(
            send.urllib.request, "urlopen", return_value=_Response(big)
        ):
            with self.assertRaises(ValueError) as ctx:
                send.send_message("token", "chat", "text")
        self.assertIn("too large", str(ctx.exception))


class DurableLedgerStrictJsonTest(unittest.TestCase):
    def test_nan_constant_is_rejected(self) -> None:
        raw = b'{"identity": ["id", "x"], "received_by": {"m": NaN}}'
        with self.assertRaises(DurableStoreError):
            merge_ledger(None, raw, LEDGER_NAME)

    def test_duplicate_keys_are_rejected(self) -> None:
        raw = b'{"identity": ["id", "x"], "received_by": {"m": "delivered", "m": "failed"}}'
        with self.assertRaises(DurableStoreError):
            merge_ledger(None, raw, LEDGER_NAME)


if __name__ == "__main__":
    unittest.main()
