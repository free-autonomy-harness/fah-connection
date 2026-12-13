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


class MainTest(unittest.TestCase):
    def test_missing_secrets_skips_without_network(self) -> None:
        stderr = io.StringIO()
        with mock.patch.dict(
            send.os.environ,
            {"TELEGRAM_BOT_TOKEN": "", "TELEGRAM_CHAT_ID": ""},
            clear=False,
        ), mock.patch.object(send, "send_with_retry") as mocked_send, redirect_stderr(stderr):
            self.assertEqual(send.main(), 0)

        mocked_send.assert_not_called()
        self.assertIn("skip", stderr.getvalue())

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

    def test_valid_event_is_appended_before_telegram_delivery(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "events.jsonl"
            registry_path = Path(directory) / "modules.json"
            registry_path.write_text(
                json.dumps({
                    "version": 1,
                    "modules": [{
                        "name": "telegram",
                        "kind": "connector",
                        "entrypoint": "connectors.telegram.send:deliver_event",
                        "subscribe": ["*"],
                        "publish": [],
                        "required_secrets": ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"],
                        "healthcheck": "connectors.telegram.send:healthcheck",
                        "enabled": True,
                    }],
                }),
                encoding="utf-8",
            )
            observed: list[tuple[dict[str, object], int]] = []

            def deliver(event: dict[str, object]) -> bool:
                observed.append((event, len(EventStore(store_path).read_events())))
                return True

            stderr = io.StringIO()
            with mock.patch.dict(
                send.os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "unit-test-token",
                    "TELEGRAM_CHAT_ID": "unit-test-chat",
                    "EVENT_JSON": json.dumps({
                        "type": "publish_dispatched",
                        "title": "published",
                        "id": "publish-1",
                        "source": "publish",
                    }),
                    "FAH_EVENT_STORE": str(store_path),
                    "FAH_MODULES": str(registry_path),
                },
                clear=False,
            ), mock.patch.object(send, "deliver_event", side_effect=deliver), redirect_stderr(stderr):
                self.assertEqual(send.main(), 0)
            stored = EventStore(store_path).read_events()

        self.assertEqual(len(observed), 1)
        event, lines_at_delivery = observed[0]
        self.assertEqual(lines_at_delivery, 1)
        self.assertEqual(event["id"], "publish-1")
        self.assertEqual(event["source"], "publish")
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0]["id"], "publish-1")
        self.assertIn("appended", stderr.getvalue())

    def test_duplicate_event_id_is_not_dispatched_twice(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "events.jsonl"
            registry_path = Path(directory) / "modules.json"
            registry_path.write_text(
                json.dumps({
                    "version": 1,
                    "modules": [{
                        "name": "telegram",
                        "kind": "connector",
                        "entrypoint": "connectors.telegram.send:deliver_event",
                        "subscribe": ["*"],
                        "publish": [],
                        "required_secrets": ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"],
                        "healthcheck": "connectors.telegram.send:healthcheck",
                        "enabled": True,
                    }],
                }),
                encoding="utf-8",
            )
            deliver = mock.Mock(return_value=True)
            payload = {
                "type": "publish_dispatched",
                "title": "published",
                "id": "publish-duplicate",
            }
            environment = {
                "TELEGRAM_BOT_TOKEN": "unit-test-token",
                "TELEGRAM_CHAT_ID": "unit-test-chat",
                "EVENT_JSON": json.dumps(payload),
                "FAH_EVENT_STORE": str(store_path),
                "FAH_MODULES": str(registry_path),
            }
            with mock.patch.dict(send.os.environ, environment, clear=False), \
                 mock.patch.object(send, "deliver_event", deliver), redirect_stderr(io.StringIO()):
                self.assertEqual(send.main(), 0)
                self.assertEqual(send.main(), 0)
            stored = EventStore(store_path).read_events()

        deliver.assert_called_once()
        self.assertEqual(len(stored), 1)

    def test_disabled_telegram_does_not_block_event_store(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "events.jsonl"
            registry_path = Path(directory) / "modules.json"
            registry_path.write_text(
                json.dumps({
                    "version": 1,
                    "modules": [{
                        "name": "telegram",
                        "kind": "connector",
                        "entrypoint": "connectors.telegram.send:deliver_event",
                        "subscribe": ["*"],
                        "publish": [],
                        "required_secrets": ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"],
                        "healthcheck": "connectors.telegram.send:healthcheck",
                        "enabled": False,
                    }],
                }),
                encoding="utf-8",
            )
            deliver = mock.Mock(return_value=True)
            with mock.patch.dict(
                send.os.environ,
                {
                    "TELEGRAM_BOT_TOKEN": "unit-test-token",
                    "TELEGRAM_CHAT_ID": "unit-test-chat",
                    "EVENT_JSON": json.dumps({
                        "type": "daily_digest",
                        "title": "daily",
                        "id": "daily-1",
                    }),
                    "FAH_EVENT_STORE": str(store_path),
                    "FAH_MODULES": str(registry_path),
                },
                clear=False,
            ), mock.patch.object(send, "deliver_event", deliver), redirect_stderr(io.StringIO()):
                self.assertEqual(send.main(), 0)
            stored = EventStore(store_path).read_events()

        deliver.assert_not_called()
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0]["id"], "daily-1")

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
