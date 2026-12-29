"""github-issue-sync: unit без сети (фейковый транспорт) + bus-интеграция dry-run."""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
MODULE_DIR = ROOT / "modules" / "github-issue-sync"
sys.path.insert(0, str(MODULE_DIR))

from github_issue_sync import github, render, sync  # noqa: E402

TOKEN = "ghp_test_secret_token_0123456789"
FIXED_NOW = "2026-12-19T12:00:00.000Z"
EVENT = {
    "schema": "fah-event/v1",
    "id": "event-1",
    "run_id": "42",
    "type": "agent_failed",
    "title": "agent failed: retry limit",
    "detail": "3 attempts exhausted",
    "url": "https://example.com/runs/42",
    "source": "harness",
    "received_at": "2026-12-19T11:59:58.000Z",
}
LIVE_ENV = {
    "GITHUB_TOKEN": TOKEN,
    "FAH_ISSUE_REPO": "owner/repo",
    "FAH_ISSUE_SYNC_MODE": "live",
}
BUS_EVENT = {"id": "bus-event-1", "type": "agent_failed", "title": "bus failure"}


def fixed_clock() -> str:
    return FIXED_NOW


def ok(payload=None, status: int = 200, headers: dict | None = None) -> github.Response:
    body = b"" if payload is None else json.dumps(payload).encode("utf-8")
    return github.Response(status, body, headers or {})


class FakeTransport:
    """Инъектируемый транспорт: очередь ответов/исключений и список вызовов."""

    def __init__(self, responses) -> None:
        self.responses = list(responses)
        self.calls: list[dict] = []

    def __call__(self, method, url, headers, body):
        self.calls.append(
            {"method": method, "url": url, "headers": dict(headers), "body": body}
        )
        if not self.responses:
            raise AssertionError(f"unexpected transport call: {method} {url}")
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def run_event(event, environ, transport, clock=fixed_clock):
    sleeps: list[float] = []
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        code = sync.consume(
            event,
            environ=environ,
            transport=transport,
            clock=clock,
            sleep=sleeps.append,
        )
    return code, stdout.getvalue(), stderr.getvalue(), sleeps


class MarkerAndTitleTest(unittest.TestCase):
    def test_marker_key_is_stable_sha256_prefix(self) -> None:
        expected = hashlib.sha256(b"event-1").hexdigest()[:32]
        self.assertEqual(render.marker_key({"id": "event-1"}), expected)
        self.assertEqual(
            render.marker_key({"id": "event-1"}), render.marker_key({"id": "event-1"})
        )
        self.assertRegex(expected, r"^[0-9a-f]{32}$")

    def test_marker_key_requires_event_id(self) -> None:
        for event in ({}, {"id": ""}, {"id": 7}, {"id": None}):
            with self.assertRaises(ValueError):
                render.marker_key(event)

    def test_marker_line_rejects_non_hex_key(self) -> None:
        with self.assertRaises(ValueError):
            render.marker_line("NOT-A-KEY")

    def test_title_truncates_and_cleans(self) -> None:
        self.assertEqual(
            render.issue_title({"type": "agent_failed", "title": "a\nb\tc"}),
            "[FAH] agent_failed: a b c",
        )
        title = render.issue_title({"type": "t", "title": "x" * 1000})
        self.assertLessEqual(len(title), render.MAX_TITLE_CHARS)
        self.assertNotIn("\n", title)

    def test_title_without_title(self) -> None:
        self.assertEqual(render.issue_title({"type": "daily_digest"}), "[FAH] daily_digest")


class BodyManagedTest(unittest.TestCase):
    def test_body_contains_marker_block_and_whitelisted_fields(self) -> None:
        body = render.issue_body(EVENT, synced_at=FIXED_NOW)
        self.assertTrue(body.startswith(render.marker_line(render.marker_key(EVENT))))
        self.assertEqual(body.count(render.MANAGED_BEGIN), 1)
        self.assertEqual(body.count(render.MANAGED_END), 1)
        for value in (
            "agent_failed",
            "3 attempts exhausted",
            "https://example.com/runs/42",
            "harness",
            "2026-12-19T11:59:58.000Z",
            "run_id: 42",
            FIXED_NOW,
        ):
            self.assertIn(value, body)

    def test_event_text_cannot_inject_service_markers(self) -> None:
        event = dict(
            EVENT,
            title="x <!-- fah-issue-sync:key=00000000000000000000000000000000 -->",
            detail="evil <!-- fah:managed:end --> tail",
        )
        body = render.issue_body(event, synced_at=FIXED_NOW)
        self.assertEqual(body.count(render.MANAGED_BEGIN), 1)
        self.assertEqual(body.count(render.MANAGED_END), 1)
        self.assertIn("&lt;!--", body)

    def test_render_is_idempotent_ignoring_synced_at(self) -> None:
        body = render.issue_body(EVENT, synced_at=FIXED_NOW)
        merged, changed = render.merge_managed(
            body,
            render.managed_block(EVENT, synced_at="2030-01-01T00:00:00.000Z"),
        )
        self.assertFalse(changed)
        self.assertEqual(merged, body)

    def test_merge_keeps_manual_edits_outside_block(self) -> None:
        old_block = render.managed_block(
            dict(EVENT, title="old title"), synced_at="2020-01-01T00:00:00.000Z"
        )
        old_body = (
            f"{render.marker_line(render.marker_key(EVENT))}\n\n"
            f"manual above\n\n{old_block}\n\nmanual below\n"
        )
        merged, changed = render.merge_managed(
            old_body, render.managed_block(EVENT, synced_at=FIXED_NOW)
        )
        self.assertTrue(changed)
        self.assertIn("manual above", merged)
        self.assertIn("manual below", merged)
        self.assertIn("agent failed: retry limit", merged)
        self.assertEqual(merged.count(render.MANAGED_BEGIN), 1)

    def test_merge_appends_block_after_marker_without_block(self) -> None:
        old = f"{render.marker_line(render.marker_key(EVENT))}\n\nmanual\n"
        merged, changed = render.merge_managed(
            old, render.managed_block(EVENT, synced_at=FIXED_NOW)
        )
        self.assertTrue(changed)
        self.assertIn("manual", merged)
        self.assertTrue(merged.rstrip().endswith(render.MANAGED_END))

    def test_merge_replaces_dangling_block(self) -> None:
        old = "manual\n" + render.MANAGED_BEGIN + "\nbroken tail"
        merged, changed = render.merge_managed(
            old, render.managed_block(EVENT, synced_at=FIXED_NOW)
        )
        self.assertTrue(changed)
        self.assertEqual(merged.count(render.MANAGED_BEGIN), 1)
        self.assertNotIn("broken tail", merged)


class ModeAndConfigTest(unittest.TestCase):
    def test_mode_live_only_exact(self) -> None:
        self.assertEqual(sync.parse_mode("live"), sync.MODE_LIVE)
        self.assertEqual(sync.parse_mode(" LIVE "), sync.MODE_LIVE)
        for value in (None, "", "maybe", "lives", "dry-run", "live!"):
            self.assertEqual(sync.parse_mode(value), sync.MODE_DRY_RUN)

    def test_valid_repo_forms(self) -> None:
        for repo in ("owner/repo", "a-b/c.d_e", "Owner_1/repo-2"):
            self.assertTrue(sync.valid_repo(repo), repo)

    def test_invalid_repo_exits_2_without_calls(self) -> None:
        for repo in (
            "owner",
            "owner/",
            "/repo",
            "own er/repo",
            "../repo",
            "owner/re..po",
            "owner/repo/extra",
            "",
        ):
            transport = FakeTransport([])
            code, _, err, _ = run_event(
                EVENT, dict(LIVE_ENV, FAH_ISSUE_REPO=repo), transport
            )
            self.assertEqual(code, sync.EXIT_INVALID, repo)
            self.assertEqual(transport.calls, [], repo)
            self.assertIn("invalid configuration", err)

    def test_missing_event_id_exits_2(self) -> None:
        transport = FakeTransport([])
        code, _, err, _ = run_event({"type": "x"}, dict(LIVE_ENV), transport)
        self.assertEqual(code, sync.EXIT_INVALID)
        self.assertEqual(transport.calls, [])
        self.assertIn("invalid event", err)


class DryRunTest(unittest.TestCase):
    def test_dry_run_is_offline_and_prints_plan(self) -> None:
        transport = FakeTransport([])
        code, out, err, _ = run_event(
            EVENT, dict(LIVE_ENV, FAH_ISSUE_SYNC_MODE="dry-run"), transport
        )
        self.assertEqual(code, 0)
        self.assertEqual(transport.calls, [])
        self.assertIn("dry-run", out)
        self.assertIn("owner/repo", out)
        self.assertIn(render.marker_key(EVENT), out)
        self.assertIn("would-create", out)
        self.assertNotIn(TOKEN, out + err)

    def test_default_mode_without_env_is_dry_run(self) -> None:
        transport = FakeTransport([])
        env = {"GITHUB_TOKEN": TOKEN, "FAH_ISSUE_REPO": "owner/repo"}
        code, out, _, _ = run_event(EVENT, env, transport)
        self.assertEqual(code, 0)
        self.assertEqual(transport.calls, [])
        self.assertIn("dry-run", out)

    def test_unknown_mode_falls_back_to_dry_run(self) -> None:
        transport = FakeTransport([])
        code, out, _, _ = run_event(
            EVENT, dict(LIVE_ENV, FAH_ISSUE_SYNC_MODE="yes-please"), transport
        )
        self.assertEqual(code, 0)
        self.assertEqual(transport.calls, [])
        self.assertIn("dry-run", out)


class LiveTest(unittest.TestCase):
    def test_create_when_lookup_is_empty(self) -> None:
        transport = FakeTransport([ok([]), ok({"number": 7}, status=201)])
        code, out, err, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        self.assertEqual([call["method"] for call in transport.calls], ["GET", "POST"])
        get, post = transport.calls
        self.assertIn(
            "/repos/owner/repo/issues?state=all&per_page=100&page=1", get["url"]
        )
        self.assertEqual(get["headers"]["Authorization"], f"Bearer {TOKEN}")
        self.assertEqual(post["url"], "https://api.github.com/repos/owner/repo/issues")
        payload = json.loads(post["body"])
        self.assertEqual(payload["title"], render.issue_title(EVENT))
        self.assertIn(render.marker_key(EVENT), payload["body"])
        self.assertIn("created issue #7", out)
        self.assertNotIn(TOKEN, out + err)

    def test_post_5xx_after_create_recovers_by_marker_without_duplicate(self) -> None:
        # POST мог примениться, а ответ потеряться: повторять POST нельзя.
        # После 5xx идёт GET-поиск по маркеру и возвращается существующее issue.
        current = render.issue_body(EVENT, synced_at="2020-01-01T00:00:00.000Z")
        transport = FakeTransport(
            [ok([]), ok({}, status=500), ok([{"number": 7, "body": current}])]
        )
        code, out, err, sleeps = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        methods = [call["method"] for call in transport.calls]
        self.assertEqual(methods, ["GET", "POST", "GET"])
        self.assertEqual(methods.count("POST"), 1)
        self.assertIn("recovered issue #7", out)
        self.assertNotIn("created issue", out)
        self.assertEqual(sleeps, [])

    def test_post_network_error_then_marker_found_returns_existing(self) -> None:
        current = render.issue_body(EVENT, synced_at="2020-01-01T00:00:00.000Z")
        transport = FakeTransport(
            [ok([]), OSError("connection reset"), ok([{"number": 8, "body": current}])]
        )
        code, out, _, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        methods = [call["method"] for call in transport.calls]
        self.assertEqual(methods, ["GET", "POST", "GET"])
        self.assertEqual(methods.count("POST"), 1)
        self.assertIn("recovered issue #8", out)

    def test_post_failure_without_existing_issue_fails_closed(self) -> None:
        # Поиск не нашёл issue: повторять POST вслепую нельзя - fail-closed.
        transport = FakeTransport([ok([]), ok({}, status=502), ok([])])
        code, out, err, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 3)
        methods = [call["method"] for call in transport.calls]
        self.assertEqual(methods, ["GET", "POST", "GET"])
        self.assertEqual(methods.count("POST"), 1)
        self.assertIn("502", err)
        self.assertNotIn("created issue", out)

    def test_post_failure_with_failing_lookup_fails_closed(self) -> None:
        # GET-проверка сама упала: исходная ошибка POST, ни одного повтора POST.
        transport = FakeTransport(
            [ok([]), ok({}, status=503), OSError("down"), OSError("down")]
        )
        code, _, err, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 3)
        methods = [call["method"] for call in transport.calls]
        self.assertEqual(methods, ["GET", "POST", "GET", "GET"])
        self.assertEqual(methods.count("POST"), 1)
        self.assertIn("503", err)

    def test_update_patches_only_changed_body(self) -> None:
        old_block = render.managed_block(
            dict(EVENT, title="old title"), synced_at="2020-01-01T00:00:00.000Z"
        )
        old_body = (
            f"{render.marker_line(render.marker_key(EVENT))}\n\n"
            f"manual note\n\n{old_block}\n"
        )
        transport = FakeTransport(
            [ok([{"number": 5, "body": old_body}]), ok({"number": 5})]
        )
        code, out, _, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        self.assertEqual([call["method"] for call in transport.calls], ["GET", "PATCH"])
        patch = transport.calls[1]
        self.assertEqual(
            patch["url"], "https://api.github.com/repos/owner/repo/issues/5"
        )
        payload = json.loads(patch["body"])
        self.assertEqual(set(payload), {"body"})
        self.assertIn("manual note", payload["body"])
        self.assertIn("agent failed: retry limit", payload["body"])
        self.assertIn("updated issue #5", out)

    def test_update_is_noop_for_unchanged_managed_content(self) -> None:
        current = render.issue_body(EVENT, synced_at="2020-01-01T00:00:00.000Z")
        transport = FakeTransport([ok([{"number": 5, "body": current}])])
        code, out, _, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        self.assertEqual(len(transport.calls), 1)
        self.assertIn("noop", out)

    def test_pagination_reads_second_page(self) -> None:
        first = [{"number": i, "body": "no marker"} for i in range(1, 101)]
        current = render.issue_body(EVENT, synced_at="2020-01-01T00:00:00.000Z")
        second = [{"number": 101, "body": current}]
        transport = FakeTransport([ok(first), ok(second)])
        code, out, _, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        self.assertEqual([call["method"] for call in transport.calls], ["GET", "GET"])
        self.assertIn("page=1", transport.calls[0]["url"])
        self.assertIn("page=2", transport.calls[1]["url"])
        self.assertIn("noop", out)

    def test_pagination_finds_marker_beyond_second_page(self) -> None:
        page = [{"number": i, "body": "no marker"} for i in range(1, 101)]
        old_body = render.issue_body(
            dict(EVENT, title="old title"), synced_at="2020-01-01T00:00:00.000Z"
        )
        third = [{"number": 101, "body": old_body}]
        transport = FakeTransport([ok(page), ok(page), ok(third), ok({"number": 101})])
        code, out, _, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        self.assertEqual(
            [call["method"] for call in transport.calls], ["GET", "GET", "GET", "PATCH"]
        )
        self.assertIn("page=3", transport.calls[2]["url"])
        self.assertEqual(
            transport.calls[3]["url"], "https://api.github.com/repos/owner/repo/issues/101"
        )
        self.assertIn("updated issue #101", out)

    def test_pagination_walks_until_empty_page(self) -> None:
        page = [{"number": i, "body": "no marker"} for i in range(100)]
        transport = FakeTransport(
            [ok(page), ok(page), ok([]), ok({"number": 9}, status=201)]
        )
        code, _, _, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        get_urls = [call["url"] for call in transport.calls if call["method"] == "GET"]
        self.assertEqual(len(get_urls), 3)
        for page_number, url in enumerate(get_urls, start=1):
            self.assertIn(f"page={page_number}", url)
        self.assertEqual(transport.calls[-1]["method"], "POST")

    def test_pagination_stops_on_short_page(self) -> None:
        transport = FakeTransport(
            [ok([{"number": 1, "body": "no marker"}] * 50), ok({"number": 9}, status=201)]
        )
        code, _, _, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        self.assertEqual([call["method"] for call in transport.calls], ["GET", "POST"])

    def test_pagination_is_capped_with_explicit_error(self) -> None:
        # Сломанный сервер всегда отдаёт полную страницу: ровно MAX_PAGES GET,
        # затем явная ошибка (exit 3 + сообщение), а не тихий обрыв/зацикливание.
        page = [{"number": i, "body": "no marker"} for i in range(100)]
        transport = FakeTransport([ok(page)] * (github.MAX_PAGES + 5))
        code, _, err, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 3)
        self.assertEqual(len(transport.calls), github.MAX_PAGES)
        self.assertTrue(all(call["method"] == "GET" for call in transport.calls))
        self.assertTrue(
            transport.calls[-1]["url"].endswith(f"page={github.MAX_PAGES}")
        )
        self.assertIn(f"MAX_PAGES={github.MAX_PAGES}", err)
        self.assertIn("pagination exceeded", err)

    def test_live_without_token_skips_without_calls(self) -> None:
        transport = FakeTransport([])
        code, _, err, _ = run_event(
            EVENT, dict(LIVE_ENV, GITHUB_TOKEN=""), transport
        )
        self.assertEqual(code, 3)
        self.assertEqual(transport.calls, [])
        self.assertIn("GITHUB_TOKEN", err)


class RetryTest(unittest.TestCase):
    def test_retry_on_429_honors_retry_after(self) -> None:
        transport = FakeTransport(
            [ok({"message": "rate"}, status=429, headers={"Retry-After": "2"}), ok([])]
        )
        sleeps: list[float] = []
        result = github.request(
            "GET", "https://api.github.com/x", headers={}, transport=transport,
            sleep=sleeps.append,
        )
        self.assertEqual(result, [])
        self.assertEqual(sleeps, [2.0])
        self.assertEqual(len(transport.calls), 2)

    def test_retry_after_is_capped(self) -> None:
        transport = FakeTransport(
            [ok({}, status=429, headers={"Retry-After": "999"}), ok([])]
        )
        sleeps: list[float] = []
        github.request(
            "GET", "https://api.github.com/x", headers={}, transport=transport,
            sleep=sleeps.append,
        )
        self.assertEqual(sleeps, [10.0])

    def test_retry_on_5xx_with_backoff(self) -> None:
        transport = FakeTransport([ok({}, status=500), ok([])])
        sleeps: list[float] = []
        github.request(
            "GET", "https://api.github.com/x", headers={}, transport=transport,
            sleep=sleeps.append,
        )
        self.assertEqual(sleeps, [0.5])

    def test_non_idempotent_5xx_is_not_retried(self) -> None:
        # POST с retry=False: ровно одна попытка, без sleep и второго вызова.
        transport = FakeTransport([ok({}, status=500)])
        sleeps: list[float] = []
        with self.assertRaises(github.ApiError) as caught:
            github.request(
                "POST", "https://api.github.com/x", headers={},
                transport=transport, sleep=sleeps.append, retry=False,
            )
        self.assertEqual(caught.exception.status, 500)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(sleeps, [])

    def test_non_idempotent_network_error_is_not_retried(self) -> None:
        transport = FakeTransport([OSError("reset")])
        sleeps: list[float] = []
        with self.assertRaises(github.ApiError) as caught:
            github.request(
                "POST", "https://api.github.com/x", headers={},
                transport=transport, sleep=sleeps.append, retry=False,
            )
        self.assertIsNone(caught.exception.status)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(sleeps, [])

    def test_no_retry_on_401_404(self) -> None:
        for status in (401, 404):
            transport = FakeTransport([ok({"message": "nope"}, status=status)])
            with self.assertRaises(github.ApiError) as caught:
                github.request(
                    "GET", "https://api.github.com/x", headers={},
                    transport=transport, sleep=lambda _: self.fail("must not sleep"),
                )
            self.assertEqual(caught.exception.status, status)
            self.assertEqual(len(transport.calls), 1)

    def test_403_without_retry_after_is_terminal(self) -> None:
        # 403 без Retry-After - это права/доступ, а не secondary rate limit.
        transport = FakeTransport([ok({"message": "nope"}, status=403)])
        with self.assertRaises(github.ApiError) as caught:
            github.request(
                "GET", "https://api.github.com/x", headers={},
                transport=transport, sleep=lambda _: self.fail("must not sleep"),
            )
        self.assertEqual(caught.exception.status, 403)
        self.assertEqual(len(transport.calls), 1)

    def test_403_secondary_rate_limit_honors_retry_after(self) -> None:
        transport = FakeTransport(
            [ok({}, status=403, headers={"Retry-After": "3"}), ok([])]
        )
        sleeps: list[float] = []
        result = github.request(
            "GET", "https://api.github.com/x", headers={}, transport=transport,
            sleep=sleeps.append,
        )
        self.assertEqual(result, [])
        self.assertEqual(sleeps, [3.0])
        self.assertEqual(len(transport.calls), 2)

    def test_403_retry_is_bounded_and_capped(self) -> None:
        transport = FakeTransport(
            [
                ok({}, status=403, headers={"Retry-After": "999"}),
                ok({}, status=403, headers={"Retry-After": "999"}),
            ]
        )
        sleeps: list[float] = []
        with self.assertRaises(github.ApiError) as caught:
            github.request(
                "GET", "https://api.github.com/x", headers={}, transport=transport,
                sleep=sleeps.append,
            )
        self.assertEqual(caught.exception.status, 403)
        self.assertEqual(sleeps, [10.0])
        self.assertEqual(len(transport.calls), 2)

    def test_5xx_exhausts_attempts(self) -> None:
        transport = FakeTransport([ok({}, status=503), ok({}, status=503)])
        sleeps: list[float] = []
        with self.assertRaises(github.ApiError) as caught:
            github.request(
                "GET", "https://api.github.com/x", headers={},
                transport=transport, sleep=sleeps.append,
            )
        self.assertEqual(caught.exception.status, 503)
        self.assertEqual(len(transport.calls), 2)
        self.assertEqual(sleeps, [0.5])

    def test_network_error_is_retried_then_fails_without_leaking(self) -> None:
        transport = FakeTransport(
            [
                OSError(f"boom https://api.github.com?token={TOKEN}"),
                OSError("again"),
            ]
        )
        with self.assertRaises(github.ApiError) as caught:
            github.request(
                "GET", "https://api.github.com/x", headers={},
                transport=transport, sleep=lambda _: None,
            )
        self.assertIsNone(caught.exception.status)
        self.assertIn("OSError", str(caught.exception))
        self.assertNotIn(TOKEN, str(caught.exception))


class ApiFailureTest(unittest.TestCase):
    def test_401_through_consume_is_skip_without_leaking(self) -> None:
        transport = FakeTransport([ok({"message": TOKEN}, status=401)])
        code, out, err, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 3)
        self.assertEqual(len(transport.calls), 1)
        self.assertIn("401", err)
        self.assertNotIn(TOKEN, out + err)

    def test_transport_exception_with_token_is_redacted(self) -> None:
        transport = FakeTransport(
            [
                OSError(
                    f"failed Bearer {TOKEN} "
                    f"https://api.github.com/repos/o/r?access_token={TOKEN}"
                ),
                OSError("again"),
            ]
        )
        code, out, err, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 3)
        self.assertNotIn(TOKEN, out + err)
        self.assertNotIn("access_token=", out + err)

    def test_pull_request_with_marker_is_not_taken_for_issue(self) -> None:
        # /issues отдаёт и PR: совпавший в теле PR маркер не должен
        # подменять issue (иначе PATCH ушёл бы в PR, а issue не создан).
        marker = render.marker_line(render.marker_key(EVENT))
        pr = {
            "number": 7,
            "body": f"fixes event\n\n{marker}\n",
            "pull_request": {"url": "https://api.github.com/repos/owner/repo/pulls/7"},
        }
        self.assertIsNone(github.find_issue([pr], marker))
        transport = FakeTransport([ok([pr]), ok({"number": 8}, status=201)])
        code, out, _, _ = run_event(EVENT, dict(LIVE_ENV), transport)
        self.assertEqual(code, 0)
        self.assertEqual([call["method"] for call in transport.calls], ["GET", "POST"])
        self.assertEqual(transport.calls[1]["url"], "https://api.github.com/repos/owner/repo/issues")
        self.assertIn("created issue #8", out)

    def test_real_issue_after_pull_request_is_found(self) -> None:
        marker = render.marker_line(render.marker_key(EVENT))
        pr = {"number": 7, "body": marker, "pull_request": {"url": "x"}}
        issue = {"number": 8, "body": f"manual\n{marker}\n"}
        self.assertEqual(github.find_issue([pr, issue], marker), (8, issue["body"]))

    def test_json_bounds_are_closed_as_api_error(self) -> None:
        # int > 4300 цифр (ValueError) и глубокая вложенность (RecursionError)
        # из json.loads не должны выходить сырым исключением из request/sync.
        bodies = (
            b'[{"n": ' + b"9" * 5000 + b"}]",
            b"[" * 100000 + b"]" * 100000,
        )
        for raw in bodies:
            with self.subTest(size=len(raw)):
                transport = FakeTransport([github.Response(200, raw)])
                with self.assertRaises(github.ApiError) as ctx:
                    github.request(
                        "GET",
                        "https://api.github.com/repos/owner/repo/issues",
                        headers={},
                        transport=transport,
                    )
                self.assertEqual(ctx.exception.status, 200)
                self.assertEqual(ctx.exception.reason, "malformed response body")
                transport = FakeTransport([github.Response(200, raw)])
                code, out, err, _ = run_event(EVENT, dict(LIVE_ENV), transport)
                self.assertEqual(code, 3)
                self.assertNotIn(TOKEN, out + err)
                self.assertIn("malformed response body", err)


class HealthcheckAndMainTest(unittest.TestCase):
    def test_healthcheck_ok_without_env(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertTrue(sync.healthcheck())
            self.assertEqual(sync.main(["--healthcheck"]), 0)

    def test_main_empty_stdin_skips(self) -> None:
        stderr = io.StringIO()
        with mock.patch.object(sys, "stdin", io.StringIO("")), contextlib.redirect_stderr(stderr):
            self.assertEqual(sync.main([]), 3)

    def test_main_invalid_event_is_fail_closed(self) -> None:
        stderr = io.StringIO()
        for raw in ("not-json", "[]", '"string"'):
            with mock.patch.object(sys, "stdin", io.StringIO(raw)), contextlib.redirect_stderr(stderr):
                self.assertEqual(sync.main([]), 2)

    def test_module_manifest_is_valid(self) -> None:
        from fah_connection.manifest import load_manifest

        module = load_manifest(MODULE_DIR / "module.yml")
        self.assertEqual(module["name"], "github-issue-sync")
        self.assertEqual(module["kind"], "connector")
        self.assertEqual(
            module["required_secrets"],
            ["GITHUB_TOKEN", "FAH_ISSUE_REPO", "FAH_ISSUE_SYNC_MODE"],
        )
        self.assertEqual(
            module["healthcheck"]["argv"],
            ["python3", "github_issue_sync/sync.py", "--healthcheck"],
        )


class BusIntegrationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        shutil.copytree(
            MODULE_DIR,
            self.base / "modules" / "github-issue-sync",
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        registry = {
            "version": 1,
            "modules": [
                {
                    "name": "github-issue-sync",
                    "repo": "free-autonomy-harness/fah-connection",
                    "manifest": "modules/github-issue-sync/module.yml",
                    "enabled": True,
                }
            ],
        }
        (self.base / "modules.json").write_text(json.dumps(registry), encoding="utf-8")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def run_bus(self, extra_env: dict) -> subprocess.CompletedProcess:
        env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(ROOT),
            "PYTHONDONTWRITEBYTECODE": "1",
            "FAH_EVENT_STORE": str(self.base / "events.jsonl"),
            "FAH_MODULES": str(self.base / "modules.json"),
            "EVENT_JSON": json.dumps(BUS_EVENT),
        }
        env.update(extra_env)
        return subprocess.run(
            [sys.executable, "-m", "fah_connection.bus"],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )

    def test_dry_run_through_bus_prints_plan_and_needs_no_network(self) -> None:
        result = self.run_bus(
            {
                "GITHUB_TOKEN": "dummy-token",
                "FAH_ISSUE_REPO": "owner/repo",
                "FAH_ISSUE_SYNC_MODE": "dry-run",
            }
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("github-issue-sync: delivered", result.stdout)
        self.assertIn(f"key={render.marker_key(BUS_EVENT)}", result.stdout)
        self.assertIn("action=would-create", result.stdout)
        self.assertNotIn("dummy-token", result.stdout + result.stderr)

    def test_missing_mode_is_missing_secrets_through_bus(self) -> None:
        result = self.run_bus(
            {"GITHUB_TOKEN": "dummy-token", "FAH_ISSUE_REPO": "owner/repo"}
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("github-issue-sync: missing-secrets", result.stdout)


if __name__ == "__main__":
    unittest.main()
