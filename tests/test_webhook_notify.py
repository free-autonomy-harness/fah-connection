"""webhook-notify: payload/HMAC, retry-классификация, redaction, healthcheck.

Сеть в тестах не используется: транспорт везде фейковый, кроме loopback-
интеграции на 127.0.0.1 (локальный HTTPServer, внешних соединений нет).
"""
from __future__ import annotations

import hashlib
import hmac
import http.client
import io
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stderr
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "modules" / "webhook-notify"))

from webhook_notify import events, signing  # noqa: E402

EVENT = {
    "schema": "fah-event/v1",
    "id": "publish-42",
    "type": "publish_dispatched",
    "title": "published #42",
    "detail": "success via minimax",
    "url": "https://example.com/run/42",
    "source": "publish",
    "received_at": "2026-12-19T11:59:58.000Z",
}
NOW = datetime(2026, 12, 19, 12, 0, 0, 120000, tzinfo=timezone.utc)
TIMESTAMP = str(int(NOW.timestamp()))
SECRET = "unit-test-secret-value"
URL = "https://hooks.example.com/notify?token=capability-token"


class FakeTransport:
    """Очередь ответов/исключений + запись всех вызовов (без сети)."""

    def __init__(self, *responses: object) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def __call__(self, url, body, headers, timeout):  # type: ignore[no-untyped-def]
        self.calls.append(
            {
                "url": url,
                "body": body,
                "headers": dict(headers),
                "timeout": timeout,
            }
        )
        item = self.responses.pop(0) if self.responses else events.Response(200)
        if isinstance(item, BaseException):
            raise item
        return item


def deliver(transport, *, now=NOW, event=EVENT, stderr=None):
    """deliver с фиксированными часами и записанными sleep (без реальных пауз)."""
    sleeps: list[float] = []
    sink = stderr if stderr is not None else io.StringIO()
    with redirect_stderr(sink):
        ok = events.deliver(
            event,
            url=URL,
            secret=SECRET,
            transport=transport,
            sleep=sleeps.append,
            clock=lambda: 0.0,
            now=now,
        )
    return ok, sleeps


class PayloadTest(unittest.TestCase):
    def test_payload_is_whitelisted_and_canonical(self) -> None:
        event = {
            "id": "evt-1",
            "type": "daily_digest",
            "title": "Дайджест",
            "secret": "must-not-leak",
            "unknown": {"nested": True},
        }
        payload = signing.render_payload(
            event, sent_at="2026-12-19T12:00:00.000Z"
        )
        self.assertEqual(
            payload,
            {
                "schema": "fah-event/v1",
                "module": "webhook-notify",
                "sent_at": "2026-12-19T12:00:00.000Z",
                "event": {
                    "id": "evt-1",
                    "type": "daily_digest",
                    "title": "Дайджест",
                    "detail": "",
                    "url": "",
                    "source": "",
                    "received_at": "",
                },
            },
        )
        self.assertEqual(
            signing.canonical_json(payload),
            (
                '{"event":{"detail":"","id":"evt-1","received_at":"","source":"",'
                '"title":"Дайджест","type":"daily_digest","url":""},'
                '"module":"webhook-notify","schema":"fah-event/v1",'
                '"sent_at":"2026-12-19T12:00:00.000Z"}'
            ).encode("utf-8"),
        )

    def test_run_id_is_included_only_when_present(self) -> None:
        without = signing.event_payload({"id": "e", "type": "t"})
        with_run = signing.event_payload({"id": "e", "type": "t", "run_id": 17})
        self.assertNotIn("run_id", without)
        self.assertEqual(with_run["run_id"], "17")

    def test_canonical_json_keeps_unicode(self) -> None:
        body = signing.canonical_json({"title": "Дайджест", "b": 1, "a": 2})
        self.assertEqual(body, '{"a":2,"b":1,"title":"Дайджест"}'.encode("utf-8"))


class SignatureTest(unittest.TestCase):
    def test_known_hmac_vector(self) -> None:
        body = (
            b'{"event":{"id":"evt-1"},"module":"webhook-notify",'
            b'"schema":"fah-event/v1","sent_at":"2026-12-19T12:00:00.000Z"}'
        )
        self.assertEqual(
            signing.sign("test-secret", "1766145600", body),
            "sha256=4ccf958f58909df3419a0706240c065ce13ef95cbebdf565a11207a231cc8dbc",
        )

    def test_signature_covers_timestamp_and_exact_body(self) -> None:
        body = b"{}"
        base = signing.sign(SECRET, "100", body)
        self.assertNotEqual(base, signing.sign(SECRET, "101", body))
        self.assertNotEqual(base, signing.sign(SECRET, "100", body + b" "))
        self.assertNotEqual(base, signing.sign(SECRET + "x", "100", body))
        self.assertTrue(base.startswith("sha256="))
        self.assertEqual(len(base), len("sha256=") + 64)

    def test_headers_match_contract(self) -> None:
        body = b'{"x":1}'
        headers = signing.headers(EVENT, SECRET, TIMESTAMP, body, attempt=2)
        self.assertEqual(
            headers,
            {
                "Content-Type": "application/json; charset=utf-8",
                "User-Agent": "fah-connection-webhook/1",
                "X-FAH-Event-Id": "publish-42",
                "X-FAH-Event-Type": "publish_dispatched",
                "X-FAH-Timestamp": TIMESTAMP,
                "X-FAH-Delivery-Attempt": "2",
                "X-FAH-Signature": signing.sign(SECRET, TIMESTAMP, body),
            },
        )

    def test_header_values_are_sanitized(self) -> None:
        self.assertEqual(signing.header_value("ok"), "ok")
        self.assertEqual(signing.header_value("a\r\nInjected: yes"), "a??Injected: yes")
        self.assertEqual(signing.header_value("тест"), "????")
        self.assertLessEqual(len(signing.header_value("x" * 1000)), 200)

    def test_long_event_ids_stay_distinct_and_header_safe(self) -> None:
        # Обрезание длинного id до 200 склеивало разные id в один заголовок и
        # ломало dedup получателя; суффикс-хэш сохраняет различимость.
        prefix = "e" * 250
        first = signing.event_id_header(prefix + "-one")
        second = signing.event_id_header(prefix + "-two")
        self.assertNotEqual(first, second)
        for value in (first, second):
            self.assertLessEqual(len(value), 200)
            self.assertRegex(value, r"^[\x20-\x7e]+$")
            self.assertNotIn("\r", value)
            self.assertNotIn("\n", value)
        # Один и тот же id на всех retry даёт тот же заголовок.
        self.assertEqual(first, signing.event_id_header(prefix + "-one"))
        body = b'{"x":1}'
        headers = signing.headers({"id": prefix + "-one"}, SECRET, TIMESTAMP, body, attempt=1)
        self.assertEqual(headers["X-FAH-Event-Id"], first)
        # Длинный id с CR/LF тоже не ломает заголовок (невалидные символы
        # заменяются до хэширования, суффикс считается по санитизированному).
        unsafe_one = signing.event_id_header("bad\r\n" + "x" * 300)
        unsafe_two = signing.event_id_header("bad\r\n" + "x" * 300)
        self.assertEqual(unsafe_one, unsafe_two)
        self.assertNotIn("\r", unsafe_one)
        self.assertNotIn("\n", unsafe_one)
        self.assertLessEqual(len(unsafe_one), 200)


class RetryTest(unittest.TestCase):
    def test_success_on_first_attempt(self) -> None:
        transport = FakeTransport(events.Response(204))
        ok, sleeps = deliver(transport)
        self.assertTrue(ok)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(sleeps, [])
        self.assertEqual(transport.calls[0]["timeout"], events.TIMEOUT_SECONDS)

    def test_503_then_success_uses_backoff(self) -> None:
        transport = FakeTransport(events.Response(503), events.Response(200))
        ok, sleeps = deliver(transport)
        self.assertTrue(ok)
        self.assertEqual(len(transport.calls), 2)
        self.assertEqual(sleeps, [0.5])

    def test_429_uses_retry_after(self) -> None:
        transport = FakeTransport(
            events.Response(429, {"Retry-After": "7"}), events.Response(200)
        )
        ok, sleeps = deliver(transport)
        self.assertTrue(ok)
        self.assertEqual(sleeps, [7.0])

    def test_429_without_valid_retry_after_uses_backoff(self) -> None:
        for value in ("soon", ""):
            with self.subTest(value=value):
                transport = FakeTransport(
                    events.Response(429, {"retry-after": value}),
                    events.Response(200),
                )
                ok, sleeps = deliver(transport)
                self.assertTrue(ok)
                self.assertEqual(sleeps, [0.5])

    def test_429_retry_after_is_clamped_to_range(self) -> None:
        for value, expected in (("-3", 0.0), ("999", 10.0)):
            with self.subTest(value=value):
                transport = FakeTransport(
                    events.Response(429, {"Retry-After": value}), events.Response(200)
                )
                ok, sleeps = deliver(transport)
                self.assertTrue(ok)
                self.assertEqual(sleeps, [expected])

    def test_5xx_exhaustion_is_fail_soft(self) -> None:
        transport = FakeTransport(
            events.Response(500), events.Response(502), events.Response(503)
        )
        with redirect_stderr(io.StringIO()):
            ok, sleeps = deliver(transport)
        self.assertFalse(ok)
        self.assertEqual(len(transport.calls), 3)
        self.assertEqual(sleeps, [0.5, 1.0])

    def test_408_is_retried(self) -> None:
        transport = FakeTransport(events.Response(408), events.Response(200))
        ok, sleeps = deliver(transport)
        self.assertTrue(ok)
        self.assertEqual(sleeps, [0.5])

    def test_4xx_is_not_retried(self) -> None:
        for status in (400, 401, 403, 404, 422):
            with self.subTest(status=status):
                transport = FakeTransport(events.Response(status))
                ok, sleeps = deliver(transport)
                self.assertFalse(ok)
                self.assertEqual(len(transport.calls), 1)
                self.assertEqual(sleeps, [])

    def test_redirect_is_not_followed_and_not_retried(self) -> None:
        transport = FakeTransport(events.Response(302, {"Location": "https://evil.example/"}))
        ok, sleeps = deliver(transport)
        self.assertFalse(ok)
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(sleeps, [])

    def test_timeout_is_retried(self) -> None:
        transport = FakeTransport(TimeoutError("timed out"), events.Response(200))
        ok, sleeps = deliver(transport)
        self.assertTrue(ok)
        self.assertEqual(len(transport.calls), 2)
        self.assertEqual(sleeps, [0.5])

    def test_network_exhaustion(self) -> None:
        transport = FakeTransport(
            OSError("down"), events.TransportError("URLError"), TimeoutError()
        )
        ok, sleeps = deliver(transport)
        self.assertFalse(ok)
        self.assertEqual(len(transport.calls), 3)
        self.assertEqual(sleeps, [0.5, 1.0])

    def test_http_exception_is_retried_and_redacted(self) -> None:
        transport = FakeTransport(
            http.client.IncompleteRead(b"capability-token", 10),
            http.client.BadStatusLine(URL),
            http.client.HTTPException(f"broken {URL} {SECRET}"),
        )
        stderr = io.StringIO()
        ok, sleeps = deliver(transport, stderr=stderr)
        self.assertFalse(ok)
        self.assertEqual(len(transport.calls), 3)
        self.assertEqual(sleeps, [0.5, 1.0])
        output = stderr.getvalue()
        self.assertIn("IncompleteRead", output)
        self.assertIn("BadStatusLine", output)
        for forbidden in (SECRET, URL, "hooks.example.com", "capability-token"):
            self.assertNotIn(forbidden, output)
        self.assertNotIn("Traceback", output)

    def test_http_exception_then_success(self) -> None:
        transport = FakeTransport(
            http.client.IncompleteRead(b"partial", 10), events.Response(200)
        )
        ok, sleeps = deliver(transport)
        self.assertTrue(ok)
        self.assertEqual(len(transport.calls), 2)
        self.assertEqual(sleeps, [0.5])

    def test_body_timestamp_and_signature_are_stable_between_attempts(self) -> None:
        transport = FakeTransport(events.Response(503), events.Response(200))
        ok, _ = deliver(transport)
        self.assertTrue(ok)
        first, second = transport.calls
        self.assertEqual(first["body"], second["body"])
        self.assertEqual(first["headers"]["X-FAH-Timestamp"], TIMESTAMP)
        self.assertEqual(second["headers"]["X-FAH-Timestamp"], TIMESTAMP)
        self.assertEqual(
            first["headers"]["X-FAH-Signature"],
            second["headers"]["X-FAH-Signature"],
        )
        self.assertEqual(first["headers"]["X-FAH-Delivery-Attempt"], "1")
        self.assertEqual(second["headers"]["X-FAH-Delivery-Attempt"], "2")
        payload = json.loads(first["body"])
        self.assertEqual(payload["sent_at"], "2026-12-19T12:00:00.120Z")

    def test_budget_stops_retries_when_time_is_exhausted(self) -> None:
        clock = {"now": 0.0}

        def transport(url, body, headers, timeout):  # type: ignore[no-untyped-def]
            clock["now"] += 5.0  # имитация таймаута попытки
            return events.Response(429 if clock["now"] == 5.0 else 500, {"Retry-After": "10"})

        sleeps: list[float] = []

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            clock["now"] += seconds

        with redirect_stderr(io.StringIO()):
            ok = events.deliver(
                EVENT,
                url=URL,
                secret=SECRET,
                transport=transport,
                sleep=sleep,
                clock=lambda: clock["now"],
                now=NOW,
            )
        self.assertFalse(ok)
        # attempt 1: 5 c + Retry-After 10; attempt 2: ещё 5 c -> бюджет 16.5 c исчерпан.
        self.assertEqual(sleeps, [10.0])


class PostTransportTest(unittest.TestCase):
    """post(): HTTPException из urllib/http.client -> TransportError без URL."""

    def post_raising(self, exc: BaseException) -> events.TransportError:
        opener = mock.Mock()
        opener.open.side_effect = exc
        with mock.patch.object(
            events.urllib.request, "build_opener", return_value=opener
        ), self.assertRaises(events.TransportError) as caught:
            events.post(URL, b"{}", {"X-Test": "1"}, 1.0)
        return caught.exception

    def test_http_exception_becomes_transport_error_without_url(self) -> None:
        cases = (
            http.client.InvalidURL(f"nonnumeric port: '1{URL}'"),
            http.client.BadStatusLine(URL),
            http.client.IncompleteRead(b"capability-token", 10),
        )
        for exc in cases:
            with self.subTest(exc=type(exc).__name__):
                error = self.post_raising(exc)
                self.assertEqual(error.reason, type(exc).__name__)
                for forbidden in (SECRET, URL, "hooks.example.com", "capability-token"):
                    self.assertNotIn(forbidden, str(error))

    def test_post_http_exception_is_fail_soft_through_deliver(self) -> None:
        stderr = io.StringIO()
        opener = mock.Mock()
        opener.open.side_effect = http.client.InvalidURL(f"bad {URL}")
        with mock.patch.object(
            events.urllib.request, "build_opener", return_value=opener
        ):
            ok, sleeps = deliver(events.post, stderr=stderr)
        self.assertFalse(ok)
        self.assertEqual(sleeps, [0.5, 1.0])
        output = stderr.getvalue()
        self.assertIn("InvalidURL", output)
        for forbidden in (SECRET, URL, "capability-token"):
            self.assertNotIn(forbidden, output)


class RedactionTest(unittest.TestCase):
    def test_logs_do_not_expose_secret_url_or_error_text(self) -> None:
        leaky = OSError(f"connect failed: {URL} secret={SECRET}")
        transport = FakeTransport(leaky, leaky, leaky)
        stderr = io.StringIO()
        ok, _ = deliver(transport, stderr=stderr)
        self.assertFalse(ok)
        output = stderr.getvalue()
        self.assertIn("attempt=1", output)
        self.assertIn("OSError", output)
        for forbidden in (SECRET, URL, "hooks.example.com", "capability-token"):
            self.assertNotIn(forbidden, output)

    def test_http_status_is_logged_without_headers_or_body(self) -> None:
        transport = FakeTransport(
            *(
                events.Response(
                    503,
                    {
                        "WWW-Authenticate": f"Bearer {SECRET}",
                        "X-Echo": URL,
                    },
                )
                for _ in range(3)
            )
        )
        stderr = io.StringIO()
        ok, _ = deliver(transport, stderr=stderr)
        self.assertFalse(ok)
        output = stderr.getvalue()
        self.assertIn("status=503", output)
        self.assertNotIn(SECRET, output)
        self.assertNotIn(URL, output)

    def test_redact_for_log_masks_secret_and_query_token(self) -> None:
        text = signing.redact_for_log(
            f"post {URL} with {SECRET}", [SECRET]
        )
        self.assertNotIn(SECRET, text)
        self.assertNotIn("capability-token", text)
        self.assertIn("***", text)


class ConsumeTest(unittest.TestCase):
    def test_missing_env_skips_without_transport(self) -> None:
        transport = FakeTransport(events.Response(200))
        with mock.patch.dict(os.environ, {}, clear=True), redirect_stderr(io.StringIO()):
            self.assertFalse(events.consume(EVENT, transport=transport))
        self.assertEqual(transport.calls, [])

    def test_invalid_url_skips_without_transport(self) -> None:
        for url in (
            "ftp://example.com/hook",
            "https:///hook",
            "https://user:pass@example.com/hook",
            "not-a-url",
        ):
            with self.subTest(url=url):
                transport = FakeTransport(events.Response(200))
                with mock.patch.dict(
                    os.environ,
                    {events.URL_ENV: url, events.SECRET_ENV: SECRET},
                    clear=True,
                ), redirect_stderr(io.StringIO()):
                    self.assertFalse(events.consume(EVENT, transport=transport))
                self.assertEqual(transport.calls, [])

    def test_valid_env_delivers(self) -> None:
        transport = FakeTransport(events.Response(200))
        with mock.patch.dict(
            os.environ,
            {events.URL_ENV: URL, events.SECRET_ENV: SECRET},
            clear=True,
        ), redirect_stderr(io.StringIO()):
            ok = events.consume(
                EVENT, transport=transport, sleep=lambda _: None, clock=lambda: 0.0, now=NOW
            )
        self.assertTrue(ok)
        self.assertEqual(transport.calls[0]["url"], URL)


class MainTest(unittest.TestCase):
    def test_empty_stdin_is_skipped(self) -> None:
        with mock.patch.object(sys, "stdin", io.StringIO("")), redirect_stderr(io.StringIO()):
            self.assertEqual(events.main([]), 3)

    def test_invalid_json_is_error(self) -> None:
        with mock.patch.object(sys, "stdin", io.StringIO("not-json")), redirect_stderr(
            io.StringIO()
        ):
            self.assertEqual(events.main([]), 2)

    def test_non_object_json_is_error(self) -> None:
        with mock.patch.object(sys, "stdin", io.StringIO("[]")), redirect_stderr(
            io.StringIO()
        ):
            self.assertEqual(events.main([]), 2)

    def test_valid_event_maps_consume_result_to_exit_code(self) -> None:
        for result, expected in ((True, 0), (False, 3)):
            with self.subTest(result=result):
                with mock.patch.object(
                    sys, "stdin", io.StringIO(json.dumps(EVENT))
                ), mock.patch.object(
                    events, "consume", return_value=result
                ) as consume:
                    self.assertEqual(events.main([]), expected)
                consume.assert_called_once()

    def test_unexpected_consume_error_is_fail_soft_exit_3_without_token(self) -> None:
        stderr = io.StringIO()
        leaky = http.client.InvalidURL(f"bad {URL} secret={SECRET}")
        with mock.patch.object(
            sys, "stdin", io.StringIO(json.dumps(EVENT))
        ), mock.patch.object(
            events, "consume", side_effect=leaky
        ), redirect_stderr(stderr):
            self.assertEqual(events.main([]), 3)
        output = stderr.getvalue()
        self.assertIn("InvalidURL", output)
        for forbidden in (SECRET, URL, "capability-token", "Traceback"):
            self.assertNotIn(forbidden, output)

    def test_healthcheck_mode(self) -> None:
        with mock.patch.object(events, "healthcheck", return_value=True):
            self.assertEqual(events.main(["--healthcheck"]), 0)
        with mock.patch.object(events, "healthcheck", return_value=False):
            self.assertEqual(events.main(["--healthcheck"]), 1)


class HealthcheckTest(unittest.TestCase):
    def test_healthcheck_is_local_and_needs_no_env(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertTrue(events.healthcheck())

    def test_healthcheck_rejects_bad_constants(self) -> None:
        with mock.patch.object(events, "TIMEOUT_SECONDS", 0):
            self.assertFalse(events.healthcheck())
        with mock.patch.object(events, "MAX_ATTEMPTS", 0):
            self.assertFalse(events.healthcheck())


class ManifestAndRegistryTest(unittest.TestCase):
    def test_manifest_is_valid_and_matches_contract(self) -> None:
        from fah_connection.manifest import load_manifest

        document = load_manifest(ROOT / "modules" / "webhook-notify" / "module.yml")
        self.assertEqual(document["name"], "webhook-notify")
        self.assertEqual(document["kind"], "connector")
        self.assertEqual(document["entrypoint"], "webhook_notify/events.py")
        self.assertEqual(
            document["subscribe"],
            ["daily_digest", "agent_failed", "publish_dispatched", "export_completed"],
        )
        self.assertEqual(document["publish"], [])
        self.assertEqual(
            document["required_secrets"], ["FAH_WEBHOOK_URL", "FAH_WEBHOOK_SECRET"]
        )
        self.assertEqual(document["healthcheck"]["type"], "command")

    def test_registry_entry_is_enabled(self) -> None:
        from fah_connection.modules import ModuleRegistry

        registry = ModuleRegistry.load(ROOT / "modules.json")
        entry = next(
            entry for entry in registry.entries if entry.name == "webhook-notify"
        )
        self.assertTrue(entry.effective_enabled)


class LoopbackReceiver:
    """Локальный HTTP-получатель на 127.0.0.1 (внешней сети нет)."""

    def __init__(self, statuses: tuple[int, ...] = ()) -> None:
        self.requests: list[dict[str, object]] = []
        self.pending = list(statuses)

        receiver = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802 - имя из stdlib
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length)
                receiver.requests.append(
                    {
                        # HTTP-имена заголовков регистронезависимы; urllib
                        # нормализует их через str.capitalize().
                        "headers": {key.lower(): value for key, value in self.headers.items()},
                        "body": body,
                        "path": self.path,
                    }
                )
                status = receiver.pending.pop(0) if receiver.pending else 200
                self.send_response(status)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args) -> None:  # тишина в тестах
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_port}/hook"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class LoopbackIntegrationTest(unittest.TestCase):
    def receiver(self, statuses: tuple[int, ...] = ()) -> LoopbackReceiver:
        receiver = LoopbackReceiver(statuses)
        self.addCleanup(receiver.close)
        return receiver

    def consume(self, receiver: LoopbackReceiver):
        sleeps: list[float] = []
        stderr = io.StringIO()
        with mock.patch.dict(
            os.environ,
            {events.URL_ENV: receiver.url, events.SECRET_ENV: SECRET},
            clear=True,
        ), redirect_stderr(stderr):
            ok = events.consume(
                EVENT,
                sleep=sleeps.append,
                clock=lambda: 0.0,
                now=NOW,
            )
        return ok, sleeps, stderr.getvalue()

    def test_real_http_post_is_delivered_and_hmac_verifies(self) -> None:
        receiver = self.receiver()
        ok, sleeps, stderr = self.consume(receiver)
        self.assertTrue(ok)
        self.assertEqual(sleeps, [])
        self.assertEqual(len(receiver.requests), 1)
        request = receiver.requests[0]
        self.assertEqual(request["path"], "/hook")
        headers = request["headers"]
        body = request["body"]
        timestamp = headers["x-fah-timestamp"]
        expected = "sha256=" + hmac.new(
            SECRET.encode(), f"{timestamp}.".encode() + body, hashlib.sha256
        ).hexdigest()
        self.assertEqual(headers["x-fah-signature"], expected)
        self.assertEqual(headers["x-fah-event-id"], EVENT["id"])
        self.assertEqual(headers["x-fah-event-type"], EVENT["type"])
        self.assertEqual(headers["x-fah-delivery-attempt"], "1")
        payload = json.loads(body)
        self.assertEqual(payload["event"]["id"], EVENT["id"])
        self.assertNotIn(SECRET, stderr)
        self.assertNotIn(receiver.url, stderr)

    def test_5xx_is_retried_over_real_http(self) -> None:
        receiver = self.receiver((500, 500))
        ok, sleeps, stderr = self.consume(receiver)
        self.assertTrue(ok)
        self.assertEqual(len(receiver.requests), 3)
        self.assertEqual(sleeps, [0.5, 1.0])
        self.assertNotIn(SECRET, stderr)

    def test_4xx_is_not_retried_over_real_http(self) -> None:
        receiver = self.receiver((400,))
        ok, sleeps, stderr = self.consume(receiver)
        self.assertFalse(ok)
        self.assertEqual(len(receiver.requests), 1)
        self.assertEqual(sleeps, [])
        self.assertIn("status=400", stderr)


class BusIntegrationTest(unittest.TestCase):
    """Реальный subprocess-модуль через EventBus (main-контракт, без сети)."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        shutil.copytree(
            ROOT / "modules" / "webhook-notify",
            self.base / "modules" / "webhook-notify",
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        registry = {
            "version": 1,
            "modules": [
                {
                    "name": "webhook-notify",
                    "repo": "free-autonomy-harness/fah-connection",
                    "manifest": "modules/webhook-notify/module.yml",
                    "enabled": True,
                }
            ],
        }
        self.registry_path = self.base / "modules.json"
        self.registry_path.write_text(json.dumps(registry), encoding="utf-8")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def bus(self):
        from fah_connection.bus import EventBus
        from fah_connection.event_store import EventStore

        return EventBus(
            EventStore(self.base / "events.jsonl"), registry_path=self.registry_path
        )

    def test_bus_delivers_stored_event_to_loopback_receiver(self) -> None:
        receiver = LoopbackReceiver()
        self.addCleanup(receiver.close)
        stderr = io.StringIO()
        with mock.patch.dict(
            os.environ,
            {events.URL_ENV: receiver.url, events.SECRET_ENV: SECRET},
            clear=False,
        ), redirect_stderr(stderr):
            result = self.bus().publish(dict(EVENT))
        self.assertTrue(result.append.appended)
        self.assertEqual(
            [(item.module, item.status) for item in result.modules],
            [("webhook-notify", "delivered")],
        )
        self.assertEqual(len(receiver.requests), 1)
        request = receiver.requests[0]
        headers = request["headers"]
        expected = "sha256=" + hmac.new(
            SECRET.encode(),
            f"{headers['x-fah-timestamp']}.".encode() + request["body"],
            hashlib.sha256,
        ).hexdigest()
        self.assertEqual(headers["x-fah-signature"], expected)
        self.assertEqual(headers["x-fah-event-type"], EVENT["type"])
        self.assertNotIn(SECRET, stderr.getvalue())
        self.assertNotIn(receiver.url, stderr.getvalue())

    def test_bus_reports_missing_secrets_without_delivery(self) -> None:
        receiver = LoopbackReceiver()
        self.addCleanup(receiver.close)
        with mock.patch.dict(
            os.environ,
            {events.URL_ENV: "", events.SECRET_ENV: ""},
            clear=False,
        ), redirect_stderr(io.StringIO()):
            result = self.bus().publish(dict(EVENT))
        self.assertEqual(
            [(item.module, item.status) for item in result.modules],
            [("webhook-notify", "missing-secrets")],
        )
        self.assertEqual(receiver.requests, [])


if __name__ == "__main__":
    unittest.main()
