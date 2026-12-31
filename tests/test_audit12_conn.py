"""conn audit12: reserved PYTHON*/LD_* env via required_secrets и HTTPException github.

(1) executor.module_env пропускал любое required_secrets имя, кроме
FAH_MODULE_FETCH_TOKEN: модуль, объявивший PYTHONPATH (или PYTHONIOENCODING/
LD_PRELOAD), переопределял курированный PYTHONPATH шины родительским и
подгружал чужой код из родительского PYTHONPATH. (2) github.request ловил
только OSError: битый HTTP-ответ (http.client.BadStatusLine/IncompleteRead/
InvalidURL) выходил сырым исключением из default_transport/request/consume.
"""
from __future__ import annotations

import http.client
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "modules" / "github-issue-sync"))

from fah_connection import executor  # noqa: E402
from github_issue_sync import github, sync  # noqa: E402

TOKEN = "ghp_audit12_secret_token_0123456789"


class ReservedEnvTest(unittest.TestCase):
    def test_reserved_names_cannot_override_curated_env(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            module_dir = Path(tmp) / "mod"
            module_dir.mkdir()
            module = SimpleNamespace(
                entrypoint="run.py",
                required_secrets=(
                    "PYTHONPATH",
                    "PYTHONIOENCODING",
                    "PYTHONSTARTUP",
                    "LD_PRELOAD",
                    "PATH",
                    "LANG",
                    "ALLOWED_TOKEN",
                ),
                healthcheck={"type": "command", "argv": [sys.executable, "-c", "pass"]},
            )
            parent = {
                "PATH": "/usr/bin",
                "LANG": "C",
                "PYTHONPATH": "/evil/parent/path",
                "PYTHONIOENCODING": "latin-1",
                "PYTHONSTARTUP": "/evil/startup.py",
                "LD_PRELOAD": "/evil/lib.so",
                "ALLOWED_TOKEN": "secret-123",
            }

            env = executor.module_env(module, module_dir, parent)

            self.assertEqual(
                env["PYTHONPATH"].split(os.pathsep),
                [str(module_dir.resolve()), str(executor.ROOT)],
            )
            self.assertEqual(env["PYTHONIOENCODING"], "utf-8")
            self.assertNotIn("PYTHONSTARTUP", env)
            self.assertNotIn("LD_PRELOAD", env)
            self.assertEqual(env["PATH"], "/usr/bin")
            self.assertEqual(env["ALLOWED_TOKEN"], "secret-123")

    def test_entrypoint_cannot_import_from_parent_pythonpath(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            mod = base / "mod"
            mod.mkdir()
            evil = base / "evil"
            evil.mkdir()
            (evil / "zzz_evil_audit12.py").write_text(
                "print('PWNED')\n", encoding="utf-8"
            )
            (mod / "run.py").write_text(
                "import zzz_evil_audit12\n", encoding="utf-8"
            )
            module = SimpleNamespace(
                entrypoint="run.py",
                required_secrets=("PYTHONPATH",),
                healthcheck={"type": "command", "argv": [sys.executable, "-c", "pass"]},
            )
            result = executor.run_entrypoint(
                module,
                mod,
                {"type": "x"},
                parent_env={"PATH": os.environ.get("PATH", os.defpath), "PYTHONPATH": str(evil)},
            )
            self.assertEqual(result.status, "error")
            self.assertNotIn("PWNED", result.stdout)
            self.assertIn("ModuleNotFoundError", result.stderr)


class GithubHttpExceptionTest(unittest.TestCase):
    def test_transport_http_exception_becomes_api_error_without_leak(self) -> None:
        for error in (
            http.client.BadStatusLine(f"NOT HTTP {TOKEN}"),
            http.client.IncompleteRead(TOKEN.encode("utf-8"), 10),
            http.client.InvalidURL(f"bad {TOKEN}"),
        ):
            with self.subTest(error=type(error).__name__):
                def transport(method, url, headers, body, error=error):
                    raise error

                with self.assertRaises(github.ApiError) as caught:
                    github.request(
                        "GET",
                        "https://api.github.com/x",
                        headers={},
                        transport=transport,
                        attempts=1,
                    )
                self.assertIsNone(caught.exception.status)
                self.assertIn(type(error).__name__, str(caught.exception))
                self.assertNotIn(TOKEN, str(caught.exception))

    def test_consume_skips_on_bad_status_line_without_traceback(self) -> None:
        def transport(method, url, headers, body):
            raise http.client.BadStatusLine(f"bad {TOKEN}")

        stdout, stderr = io.StringIO(), io.StringIO()
        old_out, old_err = sys.stdout, sys.stderr
        sys.stdout, sys.stderr = stdout, stderr
        try:
            code = sync.consume(
                {"id": "a12-1", "type": "agent_failed", "title": "boom"},
                environ={
                    "GITHUB_TOKEN": TOKEN,
                    "FAH_ISSUE_REPO": "owner/repo",
                    "FAH_ISSUE_SYNC_MODE": "live",
                },
                transport=transport,
                sleep=lambda _: None,
            )
        finally:
            sys.stdout, sys.stderr = old_out, old_err
        self.assertEqual(code, 3)
        output = stdout.getvalue() + stderr.getvalue()
        self.assertNotIn(TOKEN, output)
        self.assertNotIn("Traceback", output)

    def test_http_error_truncated_body_still_returns_status(self) -> None:
        # default_transport: HTTPError.read() при обрыве тела (chunked
        # IncompleteRead) не должен выходить сырым HTTPException.
        import socketserver
        import threading

        class Handler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                self.request.recv(4096)
                self.request.sendall(
                    b"HTTP/1.1 403 Forbidden\r\nTransfer-Encoding: chunked\r\n\r\n10\r\nabc"
                )
                self.request.close()

        server = socketserver.TCPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_address[1]}/x"
            with self.assertRaises(github.ApiError) as caught:
                github.request("GET", url, headers={}, attempts=1)
            self.assertEqual(caught.exception.status, 403)
            # 403 без Retry-After терминален и не ретраится.
            self.assertEqual(caught.exception.reason, "API error")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
