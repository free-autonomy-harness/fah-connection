"""Тесты Telegram-коннектора и его event-store интеграции."""
from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from connectors.telegram import send  # noqa: E402
from fah_connection.event_store import EventStore  # noqa: E402


class FormatEventTest(unittest.TestCase):
    def test_event_fields_have_stable_format(self) -> None:
        text = send.format_event({
            "type": "publish_dispatched",
            "title": "[fain] #43",
            "detail": "success via minimax",
            "url": "https://example.com/run",
        })
        self.assertEqual(
            text,
            "[publish_dispatched] [fain] #43\n"
            "success via minimax\n"
            "https://example.com/run",
        )

    def test_empty_optional_fields_are_omitted(self) -> None:
        self.assertEqual(
            send.format_event({"type": "daily_digest", "title": "Дайджест"}),
            "[daily_digest] Дайджест",
        )
        self.assertEqual(send.format_event({"title": "Без типа"}), "[event] Без типа")


class SendMessageTest(unittest.TestCase):
    def test_text_limit_boundary_and_payload(self) -> None:
        response = mock.MagicMock()
        response.read.return_value = b'{"ok": true}'
        response.__enter__.return_value = response

        with mock.patch.object(send.urllib.request, "urlopen", return_value=response) as urlopen:
            for length in (send.MAX_TEXT_LENGTH, send.MAX_TEXT_LENGTH + 1, 5000):
                with self.subTest(length=length):
                    result = send.send_message("test-token", "chat", "x" * length)
                    self.assertEqual(result, {"ok": True})

        self.assertEqual(urlopen.call_count, 3)
        for index, length in enumerate((send.MAX_TEXT_LENGTH, send.MAX_TEXT_LENGTH + 1, 5000)):
            request = urlopen.call_args_list[index].args[0]
            payload = json.loads(request.data.decode("utf-8"))
            self.assertEqual(payload["chat_id"], "chat")
            self.assertEqual(len(payload["text"]), min(length, send.MAX_TEXT_LENGTH))
            self.assertEqual(payload["text"], "x" * min(length, send.MAX_TEXT_LENGTH))
            self.assertTrue(payload["disable_web_page_preview"])


class SendRetryTest(unittest.TestCase):
    def test_429_uses_retry_after_then_succeeds(self) -> None:
        rate_limited = urllib.error.HTTPError(
            "https://api.telegram.org/bot-token/sendMessage",
            429,
            "Too Many",
            {},
            io.BytesIO(b'{"parameters": {"retry_after": 7}}'),
        )
        with mock.patch.object(send, "send_message", side_effect=[rate_limited, {"ok": True}]) as mocked_send, \
             mock.patch.object(send.time, "sleep", return_value=None) as sleep:
            ok = send.send_with_retry("t", "c", "text")

        self.assertTrue(ok)
        self.assertEqual(mocked_send.call_count, 2)
        sleep.assert_called_once_with(7)

    def test_5xx_then_success(self) -> None:
        for code in (500, 599):
            with self.subTest(code=code):
                server_error = urllib.error.HTTPError(
                    "https://api.telegram.org/bot-token/sendMessage",
                    code,
                    "Server Error",
                    {},
                    io.BytesIO(b"{}"),
                )
                with mock.patch.object(send, "send_message", side_effect=[server_error, {"ok": True}]) as mocked_send, \
                     mock.patch.object(send.time, "sleep", return_value=None) as sleep:
                    ok = send.send_with_retry("t", "c", "text")

                self.assertTrue(ok)
                self.assertEqual(mocked_send.call_count, 2)
                sleep.assert_called_once_with(2)

    def test_network_error_then_success(self) -> None:
        with mock.patch.object(
            send,
            "send_message",
            side_effect=[urllib.error.URLError("down"), {"ok": True}],
        ) as mocked_send, mock.patch.object(send.time, "sleep", return_value=None) as sleep:
            ok = send.send_with_retry("t", "c", "text", attempts=2)

        self.assertTrue(ok)
        self.assertEqual(mocked_send.call_count, 2)
        sleep.assert_called_once_with(2)

    def test_network_error_exhaustion_is_fail_soft(self) -> None:
        with mock.patch.object(
            send,
            "send_message",
            side_effect=urllib.error.URLError("down"),
        ) as mocked_send, mock.patch.object(send.time, "sleep", return_value=None) as sleep:
            ok = send.send_with_retry("t", "c", "text", attempts=3)

        self.assertFalse(ok)
        self.assertEqual(mocked_send.call_count, 3)
        self.assertEqual(sleep.call_args_list, [mock.call(2), mock.call(4)])

    def test_logs_do_not_expose_token_or_request_url(self) -> None:
        token = "unit-test-token-123456"
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        errors = (
            urllib.error.URLError(f"request failed: {url}"),
            urllib.error.HTTPError(url, 503, token, {}, io.BytesIO(b"{}")),
        )

        for error in errors:
            with self.subTest(error=type(error).__name__):
                stdout = io.StringIO()
                stderr = io.StringIO()
                with mock.patch.object(send, "send_message", side_effect=error), \
                     mock.patch.object(send.time, "sleep", return_value=None), \
                     redirect_stdout(stdout), redirect_stderr(stderr):
                    ok = send.send_with_retry(token, "chat", "text", attempts=2)

                self.assertFalse(ok)
                output = stdout.getvalue() + stderr.getvalue()
                self.assertNotIn(token, output)
                self.assertNotIn(url, output)

    def test_ok_false_response_is_not_delivered_and_body_is_not_logged(self) -> None:
        rejected = {
            "ok": False,
            "error_code": 400,
            "description": "Bad Request: token unit-test-token rejected",
        }
        stderr = io.StringIO()
        with mock.patch.object(send, "send_message", return_value=rejected), \
             redirect_stderr(stderr):
            ok = send.send_with_retry("unit-test-token", "chat", "text")
        self.assertFalse(ok)
        self.assertIn("400", stderr.getvalue())
        self.assertNotIn("Bad Request", stderr.getvalue())
        self.assertNotIn("unit-test-token", stderr.getvalue())

    def test_only_ok_true_counts_as_delivered(self) -> None:
        for body in ({"ok": 1}, {"ok": "true"}, {}, []):
            with self.subTest(body=body):
                with mock.patch.object(send, "send_message", return_value=body), \
                     redirect_stderr(io.StringIO()):
                    self.assertFalse(send.send_with_retry("t", "c", "text", attempts=1))

    def test_ok_false_429_waits_retry_after_then_succeeds(self) -> None:
        limited = {"ok": False, "error_code": 429, "parameters": {"retry_after": 5}}
        with mock.patch.object(send, "send_message", side_effect=[limited, {"ok": True}]) as mocked_send, \
             mock.patch.object(send.time, "sleep") as sleep:
            ok = send.send_with_retry("t", "c", "text")
        self.assertTrue(ok)
        self.assertEqual(mocked_send.call_count, 2)
        sleep.assert_called_once_with(5)

    def test_negative_retry_after_is_clamped_to_zero(self) -> None:
        rate_limited = urllib.error.HTTPError(
            "https://api.telegram.org/bot-token/sendMessage",
            429,
            "Too Many",
            {},
            io.BytesIO(b'{"parameters": {"retry_after": -5}}'),
        )
        with mock.patch.object(send, "send_message", side_effect=[rate_limited, {"ok": True}]), \
             mock.patch.object(send.time, "sleep") as sleep:
            ok = send.send_with_retry("t", "c", "text")
        self.assertTrue(ok)
        sleep.assert_called_once_with(0)


class BoundedResponseTest(unittest.TestCase):
    """Тело ответа Telegram читается не больше MAX_RESPONSE_BYTES + 1."""

    class _Body:
        def __init__(self, raw: bytes) -> None:
            self.raw = raw
            self.requests: list[int] = []

        def read(self, size: int = -1) -> bytes:
            self.requests.append(size)
            if size is None or size < 0:
                return self.raw
            return self.raw[:size]

        def close(self) -> None:
            pass

    def test_oversized_response_is_clean_malformed_skip(self) -> None:
        body = self._Body(b'{"ok": true, "pad": "' + b"x" * (send.MAX_RESPONSE_BYTES + 1) + b'"}')
        response = mock.MagicMock()
        response.read.side_effect = body.read
        response.__enter__.return_value = response
        stderr = io.StringIO()
        with mock.patch.object(send.urllib.request, "urlopen", return_value=response), \
             redirect_stderr(stderr):
            ok = send.send_with_retry("t", "c", "text", attempts=1)
        self.assertFalse(ok)
        self.assertIn("malformed API response", stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())
        self.assertEqual(body.requests, [send.MAX_RESPONSE_BYTES + 1])

    def test_response_at_exact_limit_parses_identically(self) -> None:
        prefix = b'{"ok": true, "result": {"message_id": 7}, "pad": "'
        suffix = b'"}'
        pad = send.MAX_RESPONSE_BYTES - len(prefix) - len(suffix)
        raw = prefix + b"p" * pad + suffix
        self.assertEqual(len(raw), send.MAX_RESPONSE_BYTES)
        body = self._Body(raw)
        response = mock.MagicMock()
        response.read.side_effect = body.read
        response.__enter__.return_value = response
        with mock.patch.object(send.urllib.request, "urlopen", return_value=response):
            parsed = send.send_message("t", "c", "text")
        self.assertEqual(parsed["ok"], True)
        self.assertEqual(parsed["result"], {"message_id": 7})
        self.assertEqual(body.requests, [send.MAX_RESPONSE_BYTES + 1])

    def test_deeply_nested_stdin_event_is_rejected_cleanly(self) -> None:
        with self.assertRaises(ValueError) as caught:
            with mock.patch.object(
                send.sys, "stdin", io.StringIO("[" * 60000 + "]" * 60000)
            ):
                send.read_stdin_event()
        self.assertNotIsInstance(caught.exception, RecursionError)
        self.assertIn("nested", str(caught.exception))

    def test_oversized_429_error_body_uses_default_retry_after(self) -> None:
        oversized = self._Body(b'{"parameters": {"retry_after": 99}, "pad": "' + b"x" * send.MAX_RESPONSE_BYTES + b'"}')
        rate_limited = urllib.error.HTTPError(
            "https://api.telegram.org/bot-token/sendMessage",
            429,
            "Too Many",
            {},
            oversized,
        )
        with mock.patch.object(send, "send_message", side_effect=[rate_limited, {"ok": True}]), \
             mock.patch.object(send.time, "sleep") as sleep:
            ok = send.send_with_retry("t", "c", "text")
        self.assertTrue(ok)
        sleep.assert_called_once_with(2)
        self.assertEqual(oversized.requests, [send.MAX_RESPONSE_BYTES + 1])


class MainTest(unittest.TestCase):
    def test_missing_secrets_skips_without_network(self) -> None:
        stderr = io.StringIO()
        with mock.patch.dict(
            send.os.environ,
            {"TELEGRAM_BOT_TOKEN": "", "TELEGRAM_CHAT_ID": "", "EVENT_JSON": ""},
            clear=False,
        ), mock.patch.object(send, "send_with_retry") as mocked_send, \
             mock.patch.object(sys, "stdin", io.StringIO("")), redirect_stderr(stderr):
            self.assertEqual(send.main(), 0)

        mocked_send.assert_not_called()
        self.assertIn("skip", stderr.getvalue())

    def test_healthcheck_mode_is_local(self) -> None:
        with mock.patch.object(send, "healthcheck", return_value=True):
            self.assertEqual(send.main(["--healthcheck"]), 0)
        with mock.patch.object(send, "healthcheck", return_value=False):
            self.assertEqual(send.main(["--healthcheck"]), 1)

    def test_stdin_event_is_delivered_as_module(self) -> None:
        event = {"type": "daily_digest", "title": "daily"}
        with mock.patch.object(sys, "stdin", io.StringIO(json.dumps(event))), \
             mock.patch.object(send, "deliver_event", return_value=True) as deliver:
            self.assertEqual(send.main([]), 0)
        deliver.assert_called_once_with(event)

    def test_stdin_event_skip_maps_to_exit_skipped(self) -> None:
        event = {"type": "daily_digest", "title": "daily"}
        with mock.patch.object(sys, "stdin", io.StringIO(json.dumps(event))), \
             mock.patch.object(send, "deliver_event", return_value=False):
            self.assertEqual(send.main([]), send.EXIT_SKIPPED)

    def test_non_object_event_is_fail_soft(self) -> None:
        stderr = io.StringIO()
        with mock.patch.dict(
            send.os.environ,
            {
                "TELEGRAM_BOT_TOKEN": "short-token",
                "TELEGRAM_CHAT_ID": "chat",
                "EVENT_JSON": "[]",
            },
            clear=False,
        ), mock.patch.object(send, "send_with_retry") as mocked_send, redirect_stderr(stderr):
            self.assertEqual(send.main(), 0)

        mocked_send.assert_not_called()
        self.assertIn("skip", stderr.getvalue())

    def test_valid_event_is_appended_before_dispatch(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "events.jsonl"
            stderr = io.StringIO()
            with mock.patch.dict(
                send.os.environ,
                {
                    "EVENT_JSON": json.dumps({
                        "type": "publish_dispatched",
                        "title": "published",
                        "id": "publish-1",
                        "source": "publish",
                    }),
                    "FAH_EVENT_STORE": str(store_path),
                    "FAH_MODULES": str(Path(directory) / "absent.json"),
                },
                clear=False,
            ), redirect_stderr(stderr):
                self.assertEqual(send.main(), 0)
            stored = EventStore(store_path).read_events()

        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0]["id"], "publish-1")
        self.assertIn("appended", stderr.getvalue())
        self.assertIn("[registry] invalid", stderr.getvalue())

    def test_duplicate_event_id_is_not_appended_twice(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "events.jsonl"
            payload = {
                "type": "publish_dispatched",
                "title": "published",
                "id": "publish-duplicate",
            }
            environment = {
                "EVENT_JSON": json.dumps(payload),
                "FAH_EVENT_STORE": str(store_path),
                "FAH_MODULES": str(Path(directory) / "absent.json"),
            }
            with mock.patch.dict(send.os.environ, environment, clear=False), \
                 redirect_stderr(io.StringIO()):
                self.assertEqual(send.main(), 0)
                self.assertEqual(send.main(), 0)
            stored = EventStore(store_path).read_events()

        self.assertEqual(len(stored), 1)

    def test_secret_values_are_not_written_to_event_store(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "events.jsonl"
            secret = "unit-test-secret-value"
            with mock.patch.dict(
                send.os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": secret,
                    "TELEGRAM_CHAT_ID": "unit-test-chat",
                    "EVENT_JSON": json.dumps({
                        "type": "daily_digest",
                        "title": "daily",
                        "TELEGRAM_BOT_TOKEN": secret,
                    }),
                    "FAH_EVENT_STORE": str(store_path),
                    "FAH_MODULES": str(Path(directory) / "absent.json"),
                },
                clear=False,
            ), redirect_stderr(io.StringIO()):
                self.assertEqual(send.main(), 0)

            content = store_path.read_text(encoding="utf-8")
            self.assertNotIn(secret, content)


if __name__ == "__main__":
    unittest.main()
