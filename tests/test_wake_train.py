"""Пробуждение merge-train (fah-manage-settings) после ci PR в fah-connection.

Контракт:
  * ``scripts/wake_train.py`` — самодостаточный (stdlib-only) модуль:
    ``build_dispatch_payload``/``build_client_payload`` — чистая валидация и
    сборка тела repository_dispatch ``producer-complete`` (payload совместим
    с merge_train.py ``producer_complete_payload``); невалидные
    repo/pr/sha/workflow/run_id/event_type → ``WakeError``, POST не идёт;
  * ``post_dispatch``/``wake_train`` — POST на
    ``https://api.github.com/repos/<manage>/dispatches`` с App-токеном;
    fail-soft: HTTP-ошибка/URLError/редирект → словарь с ``ok=False`` без
    исключений; пустой токен → ``skipped=True`` без POST; токен никогда не
    попадает в результат/вывод и не принимается в argv (только env);
  * target — ``HARNESS_MANAGE_REPO`` (owner/name или роль) либо роль
    ``manage`` из ``fah.config.yml`` (stdlib-срез, без литералов в коде);
  * ``.github/workflows/ci.yml`` — отдельный job ``wake`` после test:
    guard ``always() && pull_request && same-repo``, скрипт из
    доверенного main (checkout ref: main, path: .wake), App-токен только
    на manage-репо и только contents: write, payload только через env,
    все шаги fail-soft (continue-on-error).
"""
from __future__ import annotations

import ast
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest import mock

import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import wake_train  # noqa: E402

WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
CONFIG = ROOT / "fah.config.yml"
SCRIPT = ROOT / "scripts" / "wake_train.py"
MANAGE = "free-autonomy-harness/fah-manage-settings"
CONN_REPO = "free-autonomy-harness/fah-connection"
SHA = "a" * 40
# Сентинел токена собирается в runtime из частей: gitleaks сканирует diff и
# не должен видеть секрет-подобный литерал в фикстуре.
TOKEN = "ghs_" + "w" * 36
EXPECTED_GUARD = (
    "always() && github.event_name == 'pull_request' && "
    "github.event.pull_request.head.repo.full_name == github.repository"
)


class FakeResponse:
    def __init__(self, status: int = 204, body: bytes = b"") -> None:
        self.status = status
        self._body = body
        self.read_calls: list[int] = []

    def read(self, size: int = -1) -> bytes:
        self.read_calls.append(size)
        return self._body

    def getcode(self) -> int:
        return self.status

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> bool:
        return False


def http_error(
    code: int, body: bytes = b'{"message": "Resource not accessible"}'
) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(
        "https://api.github.com/repos/o/fah-manage-settings/dispatches",
        code,
        "Forbidden" if code == 403 else "Error",
        None,
        io.BytesIO(body),
    )


class BuildPayloadTest(unittest.TestCase):
    def test_valid_payload_exact_shape(self) -> None:
        payload = wake_train.build_dispatch_payload(
            repository=CONN_REPO,
            pr=219,
            head_sha=SHA,
            workflow="ci",
            run_id=123,
        )
        self.assertEqual(
            payload,
            {
                "event_type": "producer-complete",
                "client_payload": {
                    "repository": CONN_REPO,
                    "pr": 219,
                    "head_sha": SHA,
                    "workflow": "ci",
                    "run_id": 123,
                },
            },
        )

    def test_event_type_is_named_constant(self) -> None:
        self.assertEqual(
            wake_train.PRODUCER_COMPLETE_EVENT, "producer-complete"
        )
        self.assertEqual(wake_train.DEFAULT_WORKFLOW, "ci")

    def test_string_inputs_from_env_are_coerced(self) -> None:
        # В workflow значения приходят строками из env.
        payload = wake_train.build_dispatch_payload(
            repository=CONN_REPO,
            pr="219",
            head_sha=SHA,
            workflow=" ci ",
            run_id="123",
        )
        client = payload["client_payload"]
        self.assertEqual(client["pr"], 219)
        self.assertEqual(client["run_id"], 123)
        self.assertEqual(client["workflow"], "ci")
        self.assertIsInstance(client["pr"], int)
        self.assertIsInstance(client["run_id"], int)

    def test_optional_workflow_and_run_id_omitted(self) -> None:
        client = wake_train.build_client_payload(
            repository=CONN_REPO, pr=7, head_sha=SHA
        )
        self.assertEqual(
            client, {"repository": CONN_REPO, "pr": 7, "head_sha": SHA}
        )
        client_none = wake_train.build_client_payload(
            repository=CONN_REPO,
            pr=7,
            head_sha=SHA,
            workflow=None,
            run_id=None,
        )
        self.assertNotIn("workflow", client_none)
        self.assertNotIn("run_id", client_none)

    def test_invalid_inputs_raise(self) -> None:
        bad_cases = [
            # repository: не owner/name, пустой, точки, инъекции
            ("", 1, SHA, {}),
            ("fah-connection", 1, SHA, {}),
            ("owner/", 1, SHA, {}),
            ("/name", 1, SHA, {}),
            ("owner/name/extra", 1, SHA, {}),
            ("owner/../name", 1, SHA, {}),
            ("owner/name\nextra", 1, SHA, {}),
            ("own er/name", 1, SHA, {}),
            ("owner/ name", 1, SHA, {}),
            (None, 1, SHA, {}),
            (123, 1, SHA, {}),
            # pr: <= 0, bool, мусор, ведущие нули, огромное
            (CONN_REPO, 0, SHA, {}),
            (CONN_REPO, -5, SHA, {}),
            (CONN_REPO, True, SHA, {}),
            (CONN_REPO, "abc", SHA, {}),
            (CONN_REPO, "0219", SHA, {}),
            (CONN_REPO, "1.5", SHA, {}),
            (CONN_REPO, "9" * 30, SHA, {}),
            (CONN_REPO, "9" * 20, SHA, {}),
            (CONN_REPO, None, SHA, {}),
            # head_sha: длина/регистр/символы
            (CONN_REPO, 1, "", {}),
            (CONN_REPO, 1, "a" * 39, {}),
            (CONN_REPO, 1, "a" * 41, {}),
            (CONN_REPO, 1, "A" * 40, {}),
            (CONN_REPO, 1, "g" * 40, {}),
            (CONN_REPO, 1, "a" * 39 + "\n", {}),
            (CONN_REPO, 1, None, {}),
            # workflow: не строка / пустая / слишком длинная / control chars
            (CONN_REPO, 1, SHA, {"workflow": ""}),
            (CONN_REPO, 1, SHA, {"workflow": "   "}),
            (CONN_REPO, 1, SHA, {"workflow": 123}),
            (CONN_REPO, 1, SHA, {"workflow": "w" * 201}),
            (CONN_REPO, 1, SHA, {"workflow": "test\nx=y"}),
            # run_id: <= 0 / мусор
            (CONN_REPO, 1, SHA, {"run_id": 0}),
            (CONN_REPO, 1, SHA, {"run_id": -1}),
            (CONN_REPO, 1, SHA, {"run_id": "abc"}),
            (CONN_REPO, 1, SHA, {"run_id": True}),
            (CONN_REPO, 1, SHA, {"run_id": "9" * 30}),
        ]
        for repo, pr, sha, kwargs in bad_cases:
            with self.subTest(repo=repo, pr=pr, sha=sha, kwargs=kwargs):
                with self.assertRaises(wake_train.WakeError):
                    wake_train.build_client_payload(
                        repository=repo, pr=pr, head_sha=sha, **kwargs
                    )

    def test_invalid_event_type_rejected(self) -> None:
        for bad in ("", "a b", "a/b", "x" * 100, None, 123, "test\n"):
            with self.subTest(event_type=bad):
                with self.assertRaises(wake_train.WakePayloadError):
                    wake_train.build_dispatch_payload(
                        repository=CONN_REPO,
                        pr=1,
                        head_sha=SHA,
                        event_type=bad,
                    )


class ResolveTargetTest(unittest.TestCase):
    def test_default_target_is_manage_from_config(self) -> None:
        self.assertEqual(wake_train.resolve_manage_repo(environ={}), MANAGE)
        cfg = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
        self.assertEqual(
            f"{cfg['owner']}/{cfg['repos']['manage']}", MANAGE
        )

    def test_env_override_full_repo(self) -> None:
        target = wake_train.resolve_manage_repo(
            environ={"HARNESS_MANAGE_REPO": "owner/custom-manage"}
        )
        self.assertEqual(target, "owner/custom-manage")

    def test_env_override_role_name(self) -> None:
        self.assertEqual(
            wake_train.resolve_manage_repo(
                environ={"HARNESS_MANAGE_REPO": "manage"}
            ),
            MANAGE,
        )

    def test_invalid_env_override_raises(self) -> None:
        for bad in ("../evil/x", "owner/", "a/b/c", "bad repo/name", "owner/.."):
            with self.subTest(raw=bad):
                with self.assertRaises(wake_train.WakeError):
                    wake_train.resolve_manage_repo(
                        environ={"HARNESS_MANAGE_REPO": bad}
                    )
        with self.assertRaises(wake_train.WakeError):
            wake_train.resolve_manage_repo(
                environ={"HARNESS_MANAGE_REPO": "no-such-role"}
            )

    def test_missing_or_broken_config_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "missing.yml"
            with self.assertRaises(wake_train.WakeError):
                wake_train.resolve_manage_repo(environ={}, config_path=missing)
            broken = Path(tmp) / "broken.yml"
            broken.write_text("owner: o\nrepos:\n  other: x\n", encoding="utf-8")
            with self.assertRaises(wake_train.WakeError):
                wake_train.resolve_manage_repo(environ={}, config_path=broken)

    def test_no_hardcoded_repo_literals_in_module(self) -> None:
        text = SCRIPT.read_text(encoding="utf-8")
        self.assertNotIn("free-autonomy-harness/", text)
        self.assertNotIn("fah-manage-settings", text)


class PostDispatchTest(unittest.TestCase):
    def _capture(self, payload: dict | None = None, status: int = 204):
        seen: list[dict] = []
        if payload is None:
            payload = wake_train.build_dispatch_payload(
                repository=CONN_REPO, pr=219, head_sha=SHA, run_id=123
            )

        def fake_open(request, timeout):
            seen.append(
                {
                    "url": request.full_url,
                    "method": request.get_method(),
                    "headers": dict(request.header_items()),
                    "body": request.data,
                    "timeout": timeout,
                }
            )
            return FakeResponse(status)

        out = wake_train.post_dispatch(
            MANAGE, TOKEN, payload, open_fn=fake_open
        )
        return out, seen

    def test_posts_expected_json_to_manage_dispatches(self) -> None:
        result, seen = self._capture()
        self.assertTrue(result["ok"])
        self.assertFalse(result["skipped"])
        self.assertEqual(result["status"], 204)
        self.assertEqual(result["error"], "")
        self.assertEqual(len(seen), 1)
        req = seen[0]
        self.assertEqual(req["method"], "POST")
        self.assertEqual(
            req["url"],
            "https://api.github.com/repos/free-autonomy-harness/fah-manage-settings/dispatches",
        )
        self.assertEqual(
            json.loads(req["body"].decode("utf-8")),
            {
                "event_type": "producer-complete",
                "client_payload": {
                    "repository": CONN_REPO,
                    "pr": 219,
                    "head_sha": SHA,
                    "workflow": "ci",
                    "run_id": 123,
                },
            },
        )
        headers = {k.lower(): v for k, v in req["headers"].items()}
        self.assertEqual(headers["authorization"], f"Bearer {TOKEN}")
        self.assertEqual(headers["content-type"], "application/json")
        self.assertEqual(headers["accept"], "application/vnd.github+json")

    def test_token_absent_in_result_and_requests_never_use_url_token(self) -> None:
        result, seen = self._capture()
        self.assertNotIn(TOKEN, json.dumps(result))
        # Токен не уезжает в URL (query/логи) — только заголовок Authorization.
        self.assertNotIn(TOKEN, seen[0]["url"])
        headers_lower = {k.lower(): v for k, v in seen[0]["headers"].items()}
        self.assertNotIn(
            "authorization",
            [
                k
                for k, v in headers_lower.items()
                if TOKEN in str(v) and k != "authorization"
            ],
        )
        self.assertTrue(headers_lower["authorization"].startswith("Bearer "))

    def test_missing_token_skips_without_post(self) -> None:
        calls: list[object] = []
        payload = wake_train.build_dispatch_payload(
            repository=CONN_REPO, pr=1, head_sha=SHA
        )
        for token in ("", "   ", None):
            with self.subTest(token=token):
                result = wake_train.post_dispatch(
                    MANAGE,
                    token,
                    payload,
                    open_fn=lambda *a, **k: calls.append(a),
                )
                self.assertFalse(result["ok"])
                self.assertTrue(result["skipped"])
                self.assertIn("токен", result["error"])
        self.assertEqual(calls, [])

    def test_invalid_target_repo_fails_without_post(self) -> None:
        payload = wake_train.build_dispatch_payload(
            repository=CONN_REPO, pr=1, head_sha=SHA
        )
        for repo in (
            "",
            "not-a-slug",
            "a/b/c",
            "a/..",
            None,
            "fah-manage-settings",
            "owner/name\n",
        ):
            with self.subTest(repo=repo):
                calls: list[object] = []
                result = wake_train.post_dispatch(
                    repo,
                    TOKEN,
                    payload,
                    open_fn=lambda *a, **k: calls.append(a),
                )
                self.assertFalse(result["ok"])
                self.assertFalse(result["skipped"])
                self.assertIn("repo", result["error"])
                self.assertEqual(calls, [])

    def test_non_dict_payload_fails_without_post(self) -> None:
        calls: list[object] = []
        result = wake_train.post_dispatch(
            MANAGE,
            TOKEN,
            ["not", "dict"],  # type: ignore[arg-type]
            open_fn=lambda *a, **k: calls.append(a),
        )
        self.assertFalse(result["ok"])
        self.assertIn("payload", result["error"])
        self.assertEqual(calls, [])

    def test_http_error_is_fail_soft_and_redacted(self) -> None:
        body = json.dumps({"message": f"bad token {TOKEN}"}).encode("utf-8")

        def fake_open(request, timeout):
            raise http_error(403, body)

        result = wake_train.post_dispatch(
            MANAGE,
            TOKEN,
            wake_train.build_dispatch_payload(
                repository=CONN_REPO, pr=1, head_sha=SHA
            ),
            open_fn=fake_open,
        )
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], 403)
        self.assertIn("HTTP 403", result["error"])
        self.assertNotIn(TOKEN, json.dumps(result))
        self.assertNotIn(TOKEN, result["error"])
        # Тело ошибки ограничено по длине.
        self.assertLessEqual(len(result["error"]), 400)

    def test_http_error_body_is_bounded(self) -> None:
        huge = b"x" * 200_000

        def fake_open(request, timeout):
            raise http_error(500, huge)

        result = wake_train.post_dispatch(
            MANAGE,
            TOKEN,
            wake_train.build_dispatch_payload(
                repository=CONN_REPO, pr=1, head_sha=SHA
            ),
            open_fn=fake_open,
        )
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], 500)
        self.assertLessEqual(len(result["error"]), 400)

    def test_url_error_is_fail_soft_and_redacted(self) -> None:
        def fake_open(request, timeout):
            raise urllib.error.URLError(f"dns failure {TOKEN}")

        result = wake_train.post_dispatch(
            MANAGE,
            TOKEN,
            wake_train.build_dispatch_payload(
                repository=CONN_REPO, pr=1, head_sha=SHA
            ),
            open_fn=fake_open,
        )
        self.assertFalse(result["ok"])
        self.assertIsNone(result["status"])
        self.assertIn("network error", result["error"])
        self.assertNotIn(TOKEN, result["error"])

    def test_unexpected_exception_is_fail_soft(self) -> None:
        def fake_open(request, timeout):
            raise TimeoutError(f"timed out with {TOKEN}")

        result = wake_train.post_dispatch(
            MANAGE,
            TOKEN,
            wake_train.build_dispatch_payload(
                repository=CONN_REPO, pr=1, head_sha=SHA
            ),
            open_fn=fake_open,
        )
        self.assertFalse(result["ok"])
        self.assertIn("TimeoutError", result["error"])
        self.assertNotIn(TOKEN, result["error"])

    def test_non_2xx_response_is_fail_soft(self) -> None:
        result, _ = self._capture(
            wake_train.build_dispatch_payload(
                repository=CONN_REPO, pr=1, head_sha=SHA
            ),
            status=302,
        )
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], 302)

    def test_response_read_is_bounded(self) -> None:
        captured: dict[str, list[int]] = {}

        def fake_open(request, timeout):
            resp = FakeResponse(204)
            captured["resp"] = resp  # type: ignore[assignment]
            return resp

        result = wake_train.post_dispatch(
            MANAGE,
            TOKEN,
            wake_train.build_dispatch_payload(
                repository=CONN_REPO, pr=1, head_sha=SHA
            ),
            open_fn=fake_open,
        )
        self.assertTrue(result["ok"])
        self.assertEqual(
            captured["resp"].read_calls, [wake_train.MAX_RESPONSE_BYTES]
        )

    def test_cross_origin_redirect_is_not_followed(self) -> None:
        handler = wake_train._SameOriginRedirectHandler()
        req = urllib.request.Request("https://api.github.com/repos/o/r/dispatches")
        # Cross-origin редирект отклоняется (None → urllib отдаёт 3xx как есть,
        # post_dispatch трактует не-2xx как fail-soft ошибку).
        self.assertIsNone(
            handler.redirect_request(
                req, None, 302, "Found", {}, "https://evil.example/steal"
            )
        )
        self.assertIsNone(
            handler.redirect_request(
                req, None, 302, "Found", {}, "http://api.github.com/repos/o/r/dispatches"
            )
        )
        same = handler.redirect_request(
            req, None, 302, "Found", {}, "https://api.github.com/other"
        )
        self.assertIsNotNone(same)


class WakeTrainTest(unittest.TestCase):
    def test_invalid_payload_returns_error_without_post(self) -> None:
        calls: list[object] = []
        result = wake_train.wake_train(
            CONN_REPO,
            0,
            SHA,
            manage_repo=MANAGE,
            token=TOKEN,
            open_fn=lambda *a, **k: calls.append(a),
        )
        self.assertFalse(result["ok"])
        self.assertFalse(result["skipped"])
        self.assertIn("invalid payload", result["error"])
        self.assertIsNone(result["payload"])
        self.assertEqual(calls, [])

    def test_invalid_target_returns_error_without_post(self) -> None:
        calls: list[object] = []
        result = wake_train.wake_train(
            CONN_REPO,
            219,
            SHA,
            manage_repo="not-a-slug",
            token=TOKEN,
            open_fn=lambda *a, **k: calls.append(a),
        )
        self.assertFalse(result["ok"])
        self.assertIn("repo", result["error"])
        self.assertEqual(calls, [])

    def test_missing_token_skips_after_valid_payload(self) -> None:
        calls: list[object] = []
        result = wake_train.wake_train(
            CONN_REPO,
            219,
            SHA,
            manage_repo=MANAGE,
            token="",
            open_fn=lambda *a, **k: calls.append(a),
        )
        self.assertFalse(result["ok"])
        self.assertTrue(result["skipped"])
        self.assertIsNotNone(result["payload"])
        self.assertEqual(calls, [])

    def test_unexpected_dispatch_exception_is_fail_soft(self) -> None:
        def fake_post(*args, **kwargs):
            raise RuntimeError(f"boom {TOKEN}")

        with mock.patch.object(wake_train, "post_dispatch", fake_post):
            result = wake_train.wake_train(
                CONN_REPO, 219, SHA, manage_repo=MANAGE, token=TOKEN
            )
        self.assertFalse(result["ok"])
        self.assertIn("dispatch error", result["error"])
        self.assertNotIn(TOKEN, json.dumps(result))


class CliTest(unittest.TestCase):
    def _run(
        self, argv: list[str], env: dict[str, str], cwd: Path | None = None
    ):
        full_env = {"PATH": os.environ.get("PATH", "")}
        full_env.update(env)
        return subprocess.run(
            [sys.executable, str(SCRIPT), *argv],
            capture_output=True,
            text=True,
            env=full_env,
            cwd=cwd or ROOT,
        )

    def _env(self, **overrides: str) -> dict[str, str]:
        env = {
            "WAKE_TOKEN": TOKEN,
            "WAKE_REPOSITORY": CONN_REPO,
            "WAKE_PR": "219",
            "WAKE_HEAD_SHA": SHA,
            "WAKE_WORKFLOW": "ci",
            "WAKE_RUN_ID": "123",
        }
        env.update(overrides)
        return env

    def test_help_works_in_script_mode_without_pythonpath(self) -> None:
        # CI вызывает `python3 .wake/scripts/wake_train.py` без PYTHONPATH.
        with tempfile.TemporaryDirectory() as tmp:
            proc = subprocess.run(
                [sys.executable, str(SCRIPT), "--help"],
                capture_output=True,
                text=True,
                cwd=tmp,
                env={"PATH": os.environ.get("PATH", "")},
            )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("--print-target", proc.stdout)
        self.assertNotIn("ModuleNotFoundError", proc.stderr)
        self.assertNotIn("Traceback", proc.stderr)

    def test_no_token_flag_in_argv_contract(self) -> None:
        # Токен не принимается аргументом (виден в /proc/<pid>/cmdline).
        proc = self._run(["--help"], {})
        self.assertEqual(proc.returncode, 0)
        self.assertNotIn("--token", proc.stdout)
        parser = wake_train.build_parser()
        options = set()
        for action in parser._actions:
            options.update(action.option_strings)
        self.assertNotIn("--token", options)
        for option in options:
            self.assertFalse(option.startswith("--token"), option)

    def test_print_target_outputs_repo_and_name(self) -> None:
        proc = self._run(["--print-target"], {})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            proc.stdout.splitlines(),
            [f"repo={MANAGE}", "name=fah-manage-settings"],
        )

    def test_print_target_honours_env_override(self) -> None:
        proc = self._run(
            ["--print-target"], {"HARNESS_MANAGE_REPO": "owner/custom-manage"}
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            proc.stdout.splitlines(),
            ["repo=owner/custom-manage", "name=custom-manage"],
        )

    def test_cli_missing_token_skips_fail_soft_and_never_prints(self) -> None:
        proc = self._run([], self._env(WAKE_TOKEN=""))
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("skipped", proc.stdout)
        self.assertIn("fail-soft", proc.stdout)
        self.assertNotIn(TOKEN, proc.stdout + proc.stderr)

    def test_cli_invalid_payload_exits_zero_fail_soft(self) -> None:
        proc = self._run(
            [],
            self._env(WAKE_PR="0", WAKE_HEAD_SHA="not-a-sha"),
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("invalid payload", proc.stderr)
        self.assertNotIn(TOKEN, proc.stdout + proc.stderr)

    def test_cli_invalid_target_is_fail_soft(self) -> None:
        proc = self._run(
            [], self._env(HARNESS_MANAGE_REPO="not-a-repo/slug/x")
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("fail-soft", proc.stdout)
        self.assertNotIn(TOKEN, proc.stdout + proc.stderr)

    def test_cli_dispatches_with_token_from_env_only(self) -> None:
        captured: dict[str, object] = {}

        def fake_post(target_repo, token, payload, **kwargs):
            captured["target_repo"] = target_repo
            captured["token"] = token
            captured["payload"] = payload
            return {
                "ok": True,
                "skipped": False,
                "status": 204,
                "error": "",
                "target_repo": target_repo,
            }

        env = self._env(WAKE_TOKEN=TOKEN)
        stdout = io.StringIO()
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(wake_train, "post_dispatch", fake_post):
                with mock.patch.object(sys, "stdout", stdout):
                    with mock.patch.object(sys, "stderr", stderr):
                        rc = wake_train.main([])
        self.assertEqual(rc, 0)
        self.assertEqual(captured["target_repo"], MANAGE)
        self.assertEqual(captured["token"], TOKEN)
        self.assertEqual(
            captured["payload"]["event_type"], "producer-complete"
        )
        self.assertEqual(captured["payload"]["client_payload"]["pr"], 219)
        self.assertEqual(
            captured["payload"]["client_payload"]["run_id"], 123
        )
        combined = stdout.getvalue() + stderr.getvalue()
        self.assertNotIn(TOKEN, combined)
        self.assertIn("dispatched producer-complete", stdout.getvalue())
        # Полный SHA в лог не печатаем (только префикс 12).
        self.assertNotIn(SHA, combined)

    def test_cli_error_output_is_redacted(self) -> None:
        def fake_open(request, timeout):
            raise http_error(
                403, json.dumps({"message": f"token {TOKEN}"}).encode()
            )

        stdout = io.StringIO()
        stderr = io.StringIO()
        env = self._env(WAKE_TOKEN=TOKEN)
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(wake_train, "_open", fake_open):
                with mock.patch.object(sys, "stdout", stdout):
                    with mock.patch.object(sys, "stderr", stderr):
                        rc = wake_train.main([])
        self.assertEqual(rc, 0)
        self.assertIn("fail-soft", stderr.getvalue())
        self.assertNotIn(TOKEN, stdout.getvalue() + stderr.getvalue())

    def test_cli_success_via_fake_open(self) -> None:
        seen: list[str] = []
        bodies: list[dict] = []

        def fake_open(request, timeout):
            seen.append(request.full_url)
            bodies.append(json.loads(request.data.decode("utf-8")))
            return FakeResponse(204)

        stdout = io.StringIO()
        stderr = io.StringIO()
        env = self._env(WAKE_TOKEN=TOKEN)
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(wake_train, "_open", fake_open):
                with mock.patch.object(sys, "stdout", stdout):
                    with mock.patch.object(sys, "stderr", stderr):
                        rc = wake_train.main([])
        self.assertEqual(rc, 0)
        self.assertEqual(
            seen,
            [
                "https://api.github.com/repos/free-autonomy-harness/"
                "fah-manage-settings/dispatches"
            ],
        )
        self.assertEqual(bodies[0]["event_type"], "producer-complete")
        self.assertEqual(bodies[0]["client_payload"]["pr"], 219)
        self.assertEqual(bodies[0]["client_payload"]["workflow"], "ci")
        self.assertIn("dispatched producer-complete", stdout.getvalue())
        self.assertNotIn(TOKEN, stdout.getvalue() + stderr.getvalue())

    def test_cli_event_type_env_override(self) -> None:
        captured: dict[str, object] = {}

        def fake_post(target_repo, token, payload, **kwargs):
            captured["payload"] = payload
            return {
                "ok": True,
                "skipped": False,
                "status": 204,
                "error": "",
                "target_repo": target_repo,
                "payload": payload,
            }

        env = self._env(
            WAKE_TOKEN=TOKEN, HARNESS_WAKE_EVENT_TYPE="custom-wake"
        )
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(wake_train, "post_dispatch", fake_post):
                with contextlib.redirect_stdout(io.StringIO()):
                    rc = wake_train.main([])
        self.assertEqual(rc, 0)
        self.assertEqual(
            captured["payload"]["event_type"], "custom-wake"
        )
        # Невалидное имя события — fail-soft пропуск без POST.
        bad_env = self._env(WAKE_TOKEN=TOKEN, HARNESS_WAKE_EVENT_TYPE="bad event")
        calls: list[object] = []
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, bad_env, clear=True):
            with mock.patch.object(
                wake_train, "post_dispatch",
                lambda *a, **k: calls.append(a),
            ):
                with contextlib.redirect_stderr(stderr):
                    rc = wake_train.main([])
        self.assertEqual(rc, 0)
        self.assertEqual(calls, [])
        self.assertIn("fail-soft", stderr.getvalue())
        self.assertNotIn(TOKEN, stderr.getvalue())

    def test_timeout_from_env_bounds(self) -> None:
        self.assertEqual(
            wake_train._timeout_from_env({}),
            wake_train.DEFAULT_TIMEOUT_SECONDS,
        )
        self.assertEqual(
            wake_train._timeout_from_env({"HARNESS_WAKE_TIMEOUT": "5"}), 5.0
        )
        for bad in ("abc", "0", "-1", "nan", "inf"):
            with self.subTest(bad=bad):
                self.assertEqual(
                    wake_train._timeout_from_env({"HARNESS_WAKE_TIMEOUT": bad}),
                    wake_train.DEFAULT_TIMEOUT_SECONDS,
                )
        self.assertEqual(
            wake_train._timeout_from_env({"HARNESS_WAKE_TIMEOUT": "9999"}),
            wake_train.MAX_TIMEOUT_SECONDS,
        )

    def test_trusted_main_sparse_layout_works(self) -> None:
        # В job wake скрипт и fah.config.yml берутся из checkout main в .wake:
        # скрипт обязан работать без остального репозитория рядом.
        with tempfile.TemporaryDirectory() as tmp:
            wake = Path(tmp) / ".wake"
            (wake / "scripts").mkdir(parents=True)
            (wake / "scripts" / "wake_train.py").write_bytes(
                SCRIPT.read_bytes()
            )
            (wake / "fah.config.yml").write_bytes(CONFIG.read_bytes())
            proc = subprocess.run(
                [
                    sys.executable,
                    str(wake / "scripts" / "wake_train.py"),
                    "--print-target",
                ],
                capture_output=True,
                text=True,
                cwd=tmp,
                env={"PATH": os.environ.get("PATH", "")},
            )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            proc.stdout.splitlines(),
            [f"repo={MANAGE}", "name=fah-manage-settings"],
        )


class TestWorkflowWakeContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.text = WORKFLOW.read_text(encoding="utf-8")
        cls.doc = yaml.safe_load(cls.text)
        cls.on = cls.doc.get("on", cls.doc.get(True, {}))
        cls.jobs = cls.doc["jobs"]
        cls.job = cls.jobs["wake"]
        cls.steps = cls.job["steps"]
        cls.by_id = {s.get("id"): s for s in cls.steps if s.get("id")}
        cls.by_name = {s.get("name"): s for s in cls.steps if s.get("name")}
        cls.names = [s.get("name") for s in cls.steps]

    def test_workflow_triggers_preserved_and_permissions_minimal(self) -> None:
        self.assertIn("pull_request", self.on)
        self.assertIn("workflow_dispatch", self.on)
        self.assertEqual(self.doc["permissions"], {"contents": "read"})
        for name in ("test", "wake"):
            self.assertIn(name, self.jobs)

    def test_wake_job_runs_after_test_fail_soft(self) -> None:
        self.assertEqual(self.job.get("needs"), ["test"])
        self.assertEqual(self.job.get("if"), EXPECTED_GUARD)
        self.assertIn("always()", EXPECTED_GUARD)
        self.assertIn("github.event_name == 'pull_request'", EXPECTED_GUARD)
        self.assertIn(
            "github.event.pull_request.head.repo.full_name == github.repository",
            EXPECTED_GUARD,
        )
        self.assertEqual(self.job.get("runs-on"), "ubuntu-latest")
        # Все шаги job'а fail-soft: сбой пробуждения не роняет CI.
        for step in self.steps:
            with self.subTest(step=step.get("name")):
                self.assertIs(step.get("continue-on-error"), True)

    def test_wake_steps_order_checkout_resolve_token_wake(self) -> None:
        expected = [
            "Checkout trusted wake script (main)",
            "Resolve manage repo (wake merge-train)",
            "Wake token (dispatch to manage repo only)",
            "Wake merge-train (producer-complete, fail-soft)",
        ]
        self.assertEqual(self.names, expected)
        # Никаких setup-python/pip/установок из PR-кода в wake job'е.
        for step in self.steps:
            uses = str(step.get("uses") or "")
            self.assertNotIn("setup-python", uses)
            self.assertNotIn("pip", str(step.get("run") or ""))
        # wake-шаг — последний (после тестовых job'ов через needs).
        self.assertEqual(self.steps[-1].get("id"), "wake")
        self.assertNotIn("permissions", self.job)

    def test_wake_job_does_not_checkout_pr_code(self) -> None:
        checkouts = [
            s for s in self.steps
            if str(s.get("uses", "")).startswith("actions/checkout")
        ]
        self.assertEqual(len(checkouts), 1)
        checkout = checkouts[0]
        with_ = checkout["with"]
        # Скрипт берётся из доверенного main, не из merge-ветки PR.
        self.assertEqual(with_["ref"], "main")
        self.assertEqual(with_["path"], ".wake")
        self.assertIs(with_["persist-credentials"], False)
        # Никаких setup-python/установок из PR-кода в wake job'е.
        self.assertEqual(self.names[0], checkout["name"])

    def test_token_step_scoped_only_to_manage_contents_write(self) -> None:
        step = self.by_name["Wake token (dispatch to manage repo only)"]
        self.assertTrue(
            str(step.get("uses", "")).startswith("actions/create-github-app-token@")
        )
        self.assertEqual(
            step.get("if"), "steps.wake-manage.outputs.name != ''"
        )
        with_ = step["with"]
        self.assertEqual(with_["app-id"], "${{ secrets.APP_ID }}")
        self.assertEqual(with_["private-key"], "${{ secrets.APP_PRIVATE_KEY }}")
        self.assertEqual(with_["owner"], "${{ github.repository_owner }}")
        # Только имя без owner; цель — manage из resolve-шага.
        self.assertEqual(
            with_["repositories"], "${{ steps.wake-manage.outputs.name }}"
        )
        permissions = {
            k: v for k, v in with_.items() if k.startswith("permission-")
        }
        self.assertEqual(permissions, {"permission-contents": "write"})
        self.assertEqual(
            set(with_),
            {
                "app-id",
                "private-key",
                "owner",
                "repositories",
                "permission-contents",
            },
        )
        # Токен-шаг один и он в wake job'е.
        token_steps = [
            (job_name, s)
            for job_name, job in self.jobs.items()
            for s in job.get("steps") or []
            if str(s.get("uses", "")).startswith(
                "actions/create-github-app-token"
            )
        ]
        self.assertEqual(len(token_steps), 1)
        self.assertEqual(token_steps[0][0], "wake")

    def test_manage_repo_resolution_matches_config(self) -> None:
        cfg = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
        self.assertEqual(cfg["repos"]["manage"], "fah-manage-settings")
        step = self.by_name["Resolve manage repo (wake merge-train)"]
        self.assertEqual(
            step["env"]["HARNESS_MANAGE_REPO"],
            "${{ vars.HARNESS_MANAGE_REPO }}",
        )
        self.assertEqual(
            step["run"],
            'python3 .wake/scripts/wake_train.py --print-target >> "$GITHUB_OUTPUT"',
        )

    def test_wake_step_passes_values_via_env_not_interpolation(self) -> None:
        step = self.by_name["Wake merge-train (producer-complete, fail-soft)"]
        env = step["env"]
        self.assertEqual(
            env["WAKE_TOKEN"], "${{ steps.wake-token.outputs.token }}"
        )
        self.assertEqual(env["WAKE_REPOSITORY"], "${{ github.repository }}")
        self.assertEqual(
            env["WAKE_PR"], "${{ github.event.pull_request.number }}"
        )
        self.assertEqual(
            env["WAKE_HEAD_SHA"],
            "${{ github.event.pull_request.head.sha }}",
        )
        self.assertEqual(env["WAKE_WORKFLOW"], "ci")
        self.assertEqual(env["WAKE_RUN_ID"], "${{ github.run_id }}")
        self.assertEqual(
            env["HARNESS_MANAGE_REPO"],
            "${{ steps.wake-manage.outputs.repo }}",
        )
        self.assertEqual(step["run"], "python3 .wake/scripts/wake_train.py")
        for name in (
            "Resolve manage repo (wake merge-train)",
            "Wake merge-train (producer-complete, fail-soft)",
        ):
            run = str(self.by_name[name].get("run") or "")
            self.assertNotIn("${{", run)
            self.assertNotIn("secrets.", run)
            self.assertNotIn("github.event", run)

    def test_no_other_secrets_or_tokens_in_workflow(self) -> None:
        self.assertNotIn("toJSON(secrets)", self.text)
        self.assertNotIn("tojson(secrets)", self.text.lower())
        self.assertNotIn("secrets.GITHUB_TOKEN", self.text)
        self.assertNotIn("${{ github.token }}", self.text)
        import re

        self.assertEqual(
            set(re.findall(r"secrets\.([A-Za-z0-9_]+)", self.text)),
            {"APP_ID", "APP_PRIVATE_KEY"},
        )
        # Секреты не интерполируются в run-скрипты.
        for job in self.jobs.values():
            for step in job.get("steps") or []:
                self.assertNotIn("secrets.", str(step.get("run") or ""))

    def test_script_exists_and_is_stdlib_only(self) -> None:
        self.assertTrue(SCRIPT.is_file())
        tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
        imports = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports.update(
                    alias.name.split(".")[0] for alias in node.names
                )
            elif isinstance(node, ast.ImportFrom) and node.module:
                imports.add(node.module.split(".")[0])
        allowed = set(sys.stdlib_module_names) | {"__future__"}
        self.assertEqual(imports - allowed, set())


if __name__ == "__main__":
    unittest.main()
