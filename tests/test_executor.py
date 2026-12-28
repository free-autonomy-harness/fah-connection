"""Изолированный unit-test suite для fah_connection.executor."""
from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from fah_connection import executor


def _make_module(
    *,
    entrypoint: str = "run.py",
    required_secrets: tuple[str, ...] = (),
    healthcheck: dict | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        entrypoint=entrypoint,
        required_secrets=required_secrets,
        healthcheck=healthcheck or {"type": "command", "argv": [sys.executable, "-c", "pass"]},
    )


def _assert_pid_dead(pid: int, message: str) -> None:
    """Дождаться смерти pid (зомби считается мёртвым) или провалить тест."""
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        # Зомби уже мёртв: ждём только прекращения исполнения.
        try:
            state = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8").split()[2]
        except OSError:
            return
        if state == "Z":
            return
        time.sleep(0.02)
    try:
        os.kill(pid, 9)
    except ProcessLookupError:
        return
    raise AssertionError(message)


class EnvTests(unittest.TestCase):
    def test_base_env_filters_parent_and_sets_python_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            module_dir = Path(tmpdir) / "mod"
            module_dir.mkdir()
            parent = {
                "PATH": "/usr/local/bin:/usr/bin",
                "LANG": "C.UTF-8",
                "LC_ALL": "C.UTF-8",
                "TZ": "UTC",
                "TMPDIR": "/tmp",
                "PYTHONPATH": "/evil/parent/path",
                "AWS_SECRET_ACCESS_KEY": "super-secret",
                "GITHUB_TOKEN": "ghp_secret",
                "EMPTY_VAR": "",
            }

            env = executor.base_env(module_dir, parent)

            self.assertEqual(env["PATH"], "/usr/local/bin:/usr/bin")
            self.assertEqual(env["LANG"], "C.UTF-8")
            self.assertEqual(env["LC_ALL"], "C.UTF-8")
            self.assertEqual(env["TZ"], "UTC")
            self.assertEqual(env["TMPDIR"], "/tmp")
            self.assertEqual(env["PYTHONIOENCODING"], "utf-8")
            self.assertNotIn("AWS_SECRET_ACCESS_KEY", env)
            self.assertNotIn("GITHUB_TOKEN", env)
            self.assertEqual(
                env["PYTHONPATH"].split(os.pathsep),
                [str(module_dir.resolve()), str(executor.ROOT)],
            )

    def test_base_env_defaults_path_and_avoids_duplicate_root(self) -> None:
        env = executor.base_env(executor.ROOT, {"PYTHONPATH": "/ignored"})
        self.assertEqual(env["PATH"], os.defpath)
        self.assertEqual(env["PYTHONIOENCODING"], "utf-8")
        self.assertEqual(env["PYTHONPATH"].split(os.pathsep), [str(executor.ROOT)])

    def test_module_env_passes_only_non_empty_required_secrets(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            module_dir = Path(tmpdir)
            module = _make_module(required_secrets=("ALLOWED_TOKEN", "EMPTY_TOKEN", "MISSING_TOKEN"))
            parent = {
                "PATH": "/usr/bin",
                "PYTHONPATH": "/parent/pythonpath",
                "ALLOWED_TOKEN": "secret-123",
                "EMPTY_TOKEN": "",
                "OTHER_SECRET": "must-not-leak",
            }

            env = executor.module_env(module, module_dir, parent)

            self.assertEqual(env["ALLOWED_TOKEN"], "secret-123")
            self.assertNotIn("EMPTY_TOKEN", env)
            self.assertNotIn("MISSING_TOKEN", env)
            self.assertNotIn("OTHER_SECRET", env)
            self.assertEqual(env["PYTHONIOENCODING"], "utf-8")
            self.assertNotIn("/parent/pythonpath", env["PYTHONPATH"].split(os.pathsep))


class RedactTests(unittest.TestCase):
    def test_redact_longest_first_prevents_prefix_leak(self) -> None:
        text = "token=abcdef and short=abc and again=abcdef"
        redacted = executor.redact(text, ["abc", "abcdef"])
        self.assertEqual(redacted, "token=*** and short=*** and again=***")
        self.assertNotIn("def", redacted)
        self.assertNotIn("abc", redacted)

    def test_redact_ignores_empty_values_and_handles_duplicates(self) -> None:
        text = "hello secret world"
        self.assertEqual(executor.redact(text, ["", "secret", "secret"]), "hello *** world")
        self.assertEqual(executor.redact(text, ["", ""]), text)


class RunEntrypointTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.module_dir = Path(self.tempdir.name) / "mod"
        self.module_dir.mkdir()

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def _write_script(self, name: str, content: str) -> Path:
        path = self.module_dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def test_run_entrypoint_delivered_and_passes_json_stdin_and_filtered_env(self) -> None:
        self._write_script(
            "run.py",
            (
                "import json, os, sys\n"
                "payload = json.loads(sys.stdin.read())\n"
                "print(json.dumps({'event': payload, 'allowed': os.environ.get('ALLOWED'), "
                "'forbidden': os.environ.get('FORBIDDEN'), 'io': os.environ.get('PYTHONIOENCODING')}, "
                "ensure_ascii=False))\n"
            ),
        )
        module = _make_module(required_secrets=("ALLOWED",))
        event = {"type": "daily_digest", "title": "Привет, мир"}
        parent_env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "ALLOWED": "ok-secret",
            "FORBIDDEN": "nope-secret",
            "PYTHONPATH": "/bad/path",
        }

        result = executor.run_entrypoint(module, self.module_dir, event, parent_env=parent_env)

        self.assertEqual(result.status, "delivered")
        self.assertEqual(result.stderr, "")
        output = json.loads(result.stdout)
        self.assertEqual(output["event"], event)
        self.assertEqual(output["allowed"], "ok-secret")
        self.assertIsNone(output["forbidden"])
        self.assertEqual(output["io"], "utf-8")

    def test_run_entrypoint_exit_skipped_returns_skipped(self) -> None:
        self._write_script(
            "run.py",
            f"import sys\nprint('skipping')\nsys.exit({executor.EXIT_SKIPPED})\n",
        )
        module = _make_module()
        result = executor.run_entrypoint(module, self.module_dir, {"type": "x"})
        self.assertEqual(result.status, "skipped")
        self.assertIn("skipping", result.stdout)

    def test_run_entrypoint_nonzero_exit_returns_error(self) -> None:
        self._write_script(
            "run.py",
            "import sys\nprint('err', file=sys.stderr)\nsys.exit(2)\n",
        )
        module = _make_module()
        result = executor.run_entrypoint(module, self.module_dir, {"type": "x"})
        self.assertEqual(result.status, "error")
        self.assertIn("err", result.stderr)

    def test_run_entrypoint_normal_output_is_byte_exact(self) -> None:
        self._write_script(
            "run.py",
            "import sys\n"
            "sys.stdout.write('out-' + 'x' * 1000 + '-end')\n"
            "sys.stderr.write('err-' + 'y' * 10 + '-end')\n",
        )
        module = _make_module()
        result = executor.run_entrypoint(module, self.module_dir, {"type": "x"})
        self.assertEqual(result.status, "delivered")
        self.assertEqual(result.stdout, "out-" + "x" * 1000 + "-end")
        self.assertEqual(result.stderr, "err-" + "y" * 10 + "-end")
        self.assertNotIn(executor.TRUNCATED_MARKER, result.stdout)
        self.assertNotIn(executor.TRUNCATED_MARKER, result.stderr)

    def test_run_entrypoint_bounds_huge_output(self) -> None:
        # Модуль пишет 2 MiB: шина держит в памяти не больше 1 MiB на поток
        # и помечает усечение, но статус остаётся delivered.
        self.assertEqual(executor.MAX_OUTPUT_CHARS, 1024 * 1024)
        self._write_script(
            "run.py",
            "import sys\n"
            "chunk = 'a' * 65536\n"
            "for _ in range(32):\n"
            "    sys.stdout.write(chunk)\n"
            "sys.stdout.flush()\n",
        )
        module = _make_module()
        result = executor.run_entrypoint(module, self.module_dir, {"type": "x"})
        self.assertEqual(result.status, "delivered")
        self.assertLessEqual(len(result.stdout), 1024 * 1024 + 128)
        self.assertTrue(result.stdout.startswith("a" * 1024))
        self.assertTrue(result.stdout.rstrip().endswith(executor.TRUNCATED_MARKER))
        self.assertEqual(result.stderr, "")

    def test_run_entrypoint_bounds_huge_stderr(self) -> None:
        self._write_script(
            "run.py",
            "import sys\n"
            "chunk = 'b' * 65536\n"
            "for _ in range(32):\n"
            "    sys.stderr.write(chunk)\n"
            "sys.stderr.flush()\n",
        )
        module = _make_module()
        result = executor.run_entrypoint(module, self.module_dir, {"type": "x"})
        self.assertEqual(result.status, "delivered")
        self.assertEqual(result.stdout, "")
        self.assertLessEqual(len(result.stderr), 1024 * 1024 + 128)
        self.assertTrue(result.stderr.startswith("b" * 1024))
        self.assertTrue(result.stderr.rstrip().endswith(executor.TRUNCATED_MARKER))

    def test_run_entrypoint_timeout_returns_timeout(self) -> None:
        self._write_script("run.py", "import time\ntime.sleep(5)\n")
        module = _make_module()
        result = executor.run_entrypoint(module, self.module_dir, {"type": "x"}, timeout=0.05)
        self.assertEqual(result.status, "timeout")
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, "")

    def test_run_entrypoint_rejects_path_traversal_and_missing_file(self) -> None:
        outside = Path(self.tempdir.name) / "outside.py"
        outside.write_text("raise SystemExit(0)\n", encoding="utf-8")

        traversal_module = _make_module(entrypoint="../outside.py")
        missing_module = _make_module(entrypoint="does_not_exist.py")
        dir_module = _make_module(entrypoint="subdir")
        (self.module_dir / "subdir").mkdir()

        with mock.patch("fah_connection.executor.subprocess.Popen") as mock_popen:
            self.assertEqual(
                executor.run_entrypoint(traversal_module, self.module_dir, {}).status, "error"
            )
            self.assertEqual(
                executor.run_entrypoint(missing_module, self.module_dir, {}).status, "error"
            )
            self.assertEqual(
                executor.run_entrypoint(dir_module, self.module_dir, {}).status, "error"
            )
            mock_popen.assert_not_called()

    def test_run_entrypoint_oserror_returns_error(self) -> None:
        self._write_script("run.py", "pass\n")
        module = _make_module()
        with mock.patch(
            "fah_connection.executor.subprocess.Popen", side_effect=OSError("spawn failed")
        ):
            result = executor.run_entrypoint(module, self.module_dir, {})
        self.assertEqual(result.status, "error")

    @unittest.skipUnless(
        os.name == "posix" and Path("/proc/self/stat").exists(),
        "process-tree check needs POSIX /proc",
    )
    def test_run_entrypoint_timeout_kills_the_whole_process_group(self) -> None:
        self._write_script(
            "run.py",
            "import subprocess, sys, time\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            "open('child_pid.txt', 'w').write(str(child.pid))\n"
            "time.sleep(30)\n",
        )
        module = _make_module()
        result = executor.run_entrypoint(module, self.module_dir, {"type": "x"}, timeout=1.0)
        self.assertEqual(result.status, "timeout")
        pid_file = self.module_dir / "child_pid.txt"
        self.assertTrue(pid_file.exists(), "entrypoint did not write the child pid")
        _assert_pid_dead(int(pid_file.read_text(encoding="utf-8")), "child survived")

    @unittest.skipUnless(
        os.name == "posix" and Path("/proc/self/stat").exists(),
        "process-tree check needs POSIX /proc",
    )
    def test_run_entrypoint_timeout_kills_grandchild_after_leader_exited(self) -> None:
        # F1: entrypoint выходит, оставив ребёнка с открытым унаследованным pipe.
        # К моменту таймаута лидер может быть уже reap'нут (в среде ревьюера
        # communicate() на таймауте успевает сделать poll), и getpgid(pid)
        # отвечает ProcessLookupError. Группа сохранена при спавне, поэтому
        # killpg по ней всё равно обязан убить ребёнка.
        self._write_script(
            "run.py",
            "import os, subprocess, sys\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            "with open('child_pid.txt', 'w') as handle:\n"
            "    handle.write(str(child.pid))\n"
            "os._exit(0)\n",
        )
        module = _make_module()
        real_wait = subprocess.Popen.wait

        def wait_polling_on_timeout(process: subprocess.Popen, *args, **kwargs):
            try:
                return real_wait(process, *args, **kwargs)
            except subprocess.TimeoutExpired:
                # Воспроизводим F1 детерминированно: лидер reap'нут до kill.
                process.poll()
                raise

        with mock.patch.object(
            subprocess.Popen, "wait", wait_polling_on_timeout
        ):
            result = executor.run_entrypoint(module, self.module_dir, {"type": "x"}, timeout=1.0)
        self.assertEqual(result.status, "timeout")
        pid_file = self.module_dir / "child_pid.txt"
        self.assertTrue(pid_file.exists(), "entrypoint did not write the grandchild pid")
        _assert_pid_dead(
            int(pid_file.read_text(encoding="utf-8")), "grandchild survived the timeout kill"
        )

    @unittest.skipUnless(
        os.name == "posix" and Path("/proc/self/stat").exists(),
        "process-group guard check needs POSIX /proc",
    )
    def test_run_entrypoint_timeout_never_kills_the_bus_own_group(self) -> None:
        # Живая проверка: если лидер (вопреки start_new_session) оказался в
        # группе шины, killpg запрещён, иначе шина убьёт саму себя; прямой
        # процесс при этом должен быть убит и reap'нут.
        self._write_script(
            "run.py",
            "import os, time\n"
            "open('pid.txt', 'w').write(str(os.getpid()))\n"
            "time.sleep(5)\n"
            "open('survived.txt', 'w').write('yes')\n",
        )
        module = _make_module()
        with mock.patch(
            "fah_connection.executor.os.getpgid", return_value=os.getpgrp()
        ), mock.patch("fah_connection.executor.os.killpg") as mock_killpg:
            result = executor.run_entrypoint(module, self.module_dir, {"type": "x"}, timeout=1.0)
        self.assertEqual(result.status, "timeout")
        mock_killpg.assert_not_called()
        pid = int((self.module_dir / "pid.txt").read_text(encoding="utf-8"))
        self.assertFalse((self.module_dir / "survived.txt").exists())
        self.assertFalse(Path(f"/proc/{pid}").exists())

    @unittest.skipUnless(
        os.name == "posix" and Path("/proc/self/stat").exists(),
        "process-tree check needs POSIX /proc",
    )
    def test_run_entrypoint_keyboard_interrupt_kills_process_group_and_reraises(self) -> None:
        self._write_script("run.py", "import time\ntime.sleep(30)\n")
        module = _make_module()
        real_kill = executor._kill_process_group
        with mock.patch.object(
            executor, "_start_readers", side_effect=KeyboardInterrupt
        ), mock.patch(
            "fah_connection.executor._kill_process_group", wraps=real_kill
        ) as mock_kill:
            with self.assertRaises(KeyboardInterrupt):
                executor.run_entrypoint(module, self.module_dir, {"type": "x"})
        mock_kill.assert_called_once()


class CheckHealthTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.module_dir = Path(self.tempdir.name)

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_check_health_http_200_vs_non_200(self) -> None:
        ok_resp = mock.MagicMock()
        ok_resp.__enter__.return_value = ok_resp
        ok_resp.status = 200

        bad_resp = mock.MagicMock()
        bad_resp.__enter__.return_value = bad_resp
        bad_resp.status = 503

        module = _make_module(
            healthcheck={"type": "http", "url": "http://127.0.0.1:8080/health", "timeout_seconds": 1.5}
        )

        with mock.patch("fah_connection.executor.urllib.request.urlopen", return_value=ok_resp) as m:
            self.assertTrue(executor.check_health(module, self.module_dir))
            self.assertEqual(m.call_args.kwargs["timeout"], 1.5)

        with mock.patch("fah_connection.executor.urllib.request.urlopen", return_value=bad_resp):
            self.assertFalse(executor.check_health(module, self.module_dir))

        custom_module = _make_module(
            healthcheck={"type": "http", "url": "http://127.0.0.1:8080/health", "expect_status": 204}
        )
        custom_resp = mock.MagicMock()
        custom_resp.__enter__.return_value = custom_resp
        custom_resp.status = 204
        with mock.patch("fah_connection.executor.urllib.request.urlopen", return_value=custom_resp):
            self.assertTrue(executor.check_health(custom_module, self.module_dir))

    def test_check_health_http_non_2xx_matches_expect_status(self) -> None:
        # Манифест разрешает expect_status 100..599; urlopen на 404/503
        # поднимает HTTPError, и healthcheck обязан сравнить его код.
        import threading
        from http.server import BaseHTTPRequestHandler, HTTPServer

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/404":
                    self.send_response(404)
                else:
                    self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            base = f"http://127.0.0.1:{port}"
            expect_404 = _make_module(
                healthcheck={"type": "http", "url": f"{base}/404", "expect_status": 404}
            )
            expect_200 = _make_module(
                healthcheck={"type": "http", "url": f"{base}/404", "expect_status": 200}
            )
            expect_200_on_200 = _make_module(
                healthcheck={"type": "http", "url": f"{base}/200", "expect_status": 200}
            )
            expect_404_on_200 = _make_module(
                healthcheck={"type": "http", "url": f"{base}/200", "expect_status": 404}
            )
            self.assertTrue(executor.check_health(expect_404, self.module_dir))
            self.assertFalse(executor.check_health(expect_200, self.module_dir))
            self.assertTrue(executor.check_health(expect_200_on_200, self.module_dir))
            self.assertFalse(executor.check_health(expect_404_on_200, self.module_dir))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_check_health_tcp_success_and_failure(self) -> None:
        module = _make_module(
            healthcheck={"type": "tcp", "host": "127.0.0.1", "port": 9000, "timeout_seconds": 2.0}
        )
        conn = mock.MagicMock()
        conn.__enter__.return_value = conn

        with mock.patch("fah_connection.executor.socket.create_connection", return_value=conn) as m:
            self.assertTrue(executor.check_health(module, self.module_dir))
            m.assert_called_once_with(("127.0.0.1", 9000), timeout=2.0)

        with mock.patch(
            "fah_connection.executor.socket.create_connection",
            side_effect=OSError("connection refused secret-detail"),
        ):
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                self.assertFalse(executor.check_health(module, self.module_dir))
            self.assertEqual(out.getvalue(), "")
            self.assertEqual(err.getvalue(), "")

    def test_check_health_command_empty_returns_false(self) -> None:
        for cmd in ("", "   \t  "):
            module = _make_module(healthcheck={"type": "command", "command": cmd})
            with mock.patch("fah_connection.executor.subprocess.Popen") as mock_popen:
                self.assertFalse(executor.check_health(module, self.module_dir))
                mock_popen.assert_not_called()

    def test_check_health_command_passes_shell_metacharacters_literally_without_shell(self) -> None:
        marker = self.module_dir / "pwned.txt"
        cmd = f"{sys.executable} -c 'import sys; assert sys.argv[1:] == [\";\", \"|\", \">\", \"{marker}\"]' ; | > {marker}"
        module = _make_module(healthcheck={"type": "command", "command": cmd})

        with mock.patch(
            "fah_connection.executor.subprocess.Popen", wraps=subprocess.Popen
        ) as spy_popen:
            self.assertTrue(executor.check_health(module, self.module_dir))
            self.assertNotIn("shell", spy_popen.call_args.kwargs)
        self.assertFalse(marker.exists())

    @unittest.skipUnless(
        os.name == "posix" and Path("/proc/self/stat").exists(),
        "process-tree check needs POSIX /proc",
    )
    def test_check_health_command_timeout_kills_the_whole_process_group(self) -> None:
        script = (
            "import subprocess, sys, time\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            "open('health_child_pid.txt', 'w').write(str(child.pid))\n"
            "time.sleep(30)\n"
        )
        module = _make_module(
            healthcheck={"type": "command", "argv": [sys.executable, "-c", script]}
        )
        self.assertFalse(executor.check_health(module, self.module_dir, timeout=1.0))
        pid_file = self.module_dir / "health_child_pid.txt"
        self.assertTrue(pid_file.exists(), "healthcheck did not write the child pid")
        _assert_pid_dead(
            int(pid_file.read_text(encoding="utf-8")), "healthcheck child survived"
        )

    @unittest.skipUnless(
        os.name == "posix" and Path("/proc/self/stat").exists(),
        "process-tree check needs POSIX /proc",
    )
    def test_check_health_command_success_kills_background_child(self) -> None:
        # Успешная проба тоже чистит группу: команда спавнит фонового ребёнка,
        # пишет его pid и выходит 0. Иначе healthcheck оставлял бы демонов.
        script = (
            "import subprocess, sys\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            "open('bg_child_pid.txt', 'w').write(str(child.pid))\n"
        )
        module = _make_module(
            healthcheck={"type": "command", "argv": [sys.executable, "-c", script]}
        )
        self.assertTrue(executor.check_health(module, self.module_dir))
        pid_file = self.module_dir / "bg_child_pid.txt"
        self.assertTrue(pid_file.exists(), "healthcheck did not write the background child pid")
        _assert_pid_dead(
            int(pid_file.read_text(encoding="utf-8")),
            "background child survived a successful healthcheck",
        )

    def test_check_health_keyboard_interrupt_kills_process_group_and_reraises(self) -> None:
        module = _make_module(
            healthcheck={"type": "argv", "argv": [sys.executable, "-c", "pass"]}
        )
        real_kill = executor._kill_process_group
        with mock.patch.object(
            subprocess.Popen, "communicate", side_effect=KeyboardInterrupt
        ), mock.patch(
            "fah_connection.executor._kill_process_group", wraps=real_kill
        ) as mock_kill:
            with self.assertRaises(KeyboardInterrupt):
                executor.check_health(module, self.module_dir)
        mock_kill.assert_called_once()

    def test_check_health_argv_runs_with_base_env_without_secrets(self) -> None:
        module = _make_module(
            required_secrets=("MY_SECRET",),
            healthcheck={
                "type": "argv",
                "argv": [sys.executable, "-c", "import os, sys; sys.exit(0 if 'MY_SECRET' not in os.environ else 1)"],
            },
        )
        parent_env = {"PATH": os.environ.get("PATH", os.defpath), "MY_SECRET": "top-secret"}
        self.assertTrue(executor.check_health(module, self.module_dir, parent_env=parent_env))

        failing = _make_module(
            healthcheck={"type": "argv", "argv": [sys.executable, "-c", "import sys; sys.exit(1)"]}
        )
        self.assertFalse(executor.check_health(failing, self.module_dir))

    def test_check_health_fail_closed_on_exceptions_without_leaking_error_text(self) -> None:
        cases = [
            _make_module(healthcheck={"type": "http", "url": "http://127.0.0.1/x"}),
            _make_module(healthcheck={"type": "command", "command": "unclosed 'quote"}),
            _make_module(healthcheck={"type": "argv"}),
            SimpleNamespace(entrypoint="run.py", required_secrets=(), healthcheck=None),
        ]

        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            with mock.patch(
                "fah_connection.executor.urllib.request.urlopen",
                side_effect=RuntimeError("sensitive-http-error-text"),
            ):
                self.assertFalse(executor.check_health(cases[0], self.module_dir))

            for mod in cases[1:]:
                self.assertFalse(executor.check_health(mod, self.module_dir))

            sysexit_mod = _make_module(healthcheck={"type": "http", "url": "http://127.0.0.1/x"})
            with mock.patch(
                "fah_connection.executor.urllib.request.urlopen",
                side_effect=SystemExit("sensitive-sysexit"),
            ):
                self.assertFalse(executor.check_health(sysexit_mod, self.module_dir))

            timeout_mod = _make_module(
                healthcheck={"type": "argv", "argv": [sys.executable, "-c", "import time; time.sleep(5)"]}
            )
            self.assertFalse(executor.check_health(timeout_mod, self.module_dir, timeout=0.05))

        self.assertEqual(out.getvalue(), "")
        self.assertEqual(err.getvalue(), "")
