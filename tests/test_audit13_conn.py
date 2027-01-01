"""Регрессионные тесты аудита-13 свободных модулей fah-connection."""
from __future__ import annotations

import http.client
import io
import os
import tempfile
import unittest
import urllib.error
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

from connectors.telegram import send
from fah_connection import durable_store
from github_issue_sync import github
from scripts import wake_train


class WakeTrainConfigReadTest(unittest.TestCase):
    def test_rejects_symlink_config_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "real.yml"
            target.write_text("owner: org\nrepos:\n  manage: m\n", encoding="utf-8")
            link = root / "fah.config.yml"
            link.symlink_to(target)
            with self.assertRaises(wake_train.WakeError):
                wake_train.resolve_manage_repo(environ={}, config_path=link)

    def test_rejects_fifo_config_without_blocking(self) -> None:
        if not hasattr(os, "mkfifo"):
            self.skipTest("mkfifo unavailable")
        with tempfile.TemporaryDirectory() as tmp:
            fifo = Path(tmp) / "fah.config.yml"
            os.mkfifo(fifo)
            with self.assertRaises(wake_train.WakeError):
                wake_train.resolve_manage_repo(environ={}, config_path=fifo)

    def test_rejects_oversized_config_bounded_read(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "fah.config.yml"
            cfg.write_bytes(b"a" * (wake_train.MAX_CONFIG_BYTES + 16))
            with self.assertRaises(wake_train.WakeError):
                wake_train.resolve_manage_repo(environ={}, config_path=cfg)


class TelegramSendHttpExceptionTest(unittest.TestCase):
    def test_http_exception_is_retried_and_fail_soft(self) -> None:
        token = "secret-bot-token-123"
        stderr = io.StringIO()
        with mock.patch.object(
            send,
            "send_message",
            side_effect=[
                http.client.BadStatusLine("https://api.telegram.org/bot" + token),
                http.client.IncompleteRead(b"partial"),
            ],
        ) as mocked_send, mock.patch.object(
            send.time, "sleep", return_value=None
        ) as sleep, redirect_stderr(stderr):
            ok = send.send_with_retry(token, "chat", "hello", attempts=2)

        self.assertFalse(ok)
        self.assertEqual(mocked_send.call_count, 2)
        sleep.assert_called_once_with(2)
        self.assertNotIn(token, stderr.getvalue())
        self.assertIn("network error", stderr.getvalue())

    def test_http_error_is_closed_and_429_incomplete_read_uses_default_delay(self) -> None:
        class _BrokenStream(io.BytesIO):
            def read(self, size: int | None = -1) -> bytes:
                raise http.client.IncompleteRead(b"")

        err = urllib.error.HTTPError(
            "https://api.telegram.org/bot-t/sendMessage",
            429,
            "Too Many",
            {},
            _BrokenStream(),
        )
        with mock.patch.object(
            send, "send_message", side_effect=[err, {"ok": True}]
        ), mock.patch.object(send.time, "sleep", return_value=None) as sleep:
            ok = send.send_with_retry("t", "c", "hi", attempts=2)

        self.assertTrue(ok)
        self.assertTrue(err.closed)
        sleep.assert_called_once_with(2)


class GithubRequestValueErrorTest(unittest.TestCase):
    def test_value_error_from_transport_wrapped_as_api_error_without_token(self) -> None:
        token = "ghp_secret_token_value_123456"

        def bad_transport(method, url, headers, body):
            raise ValueError(f"invalid url with {token}")

        with self.assertRaises(github.ApiError) as ctx:
            github.request(
                "GET",
                "https://api.github.com/repos/o/r/issues",
                headers=github.auth_headers(token),
                transport=bad_transport,
                attempts=1,
            )

        self.assertIsNone(ctx.exception.status)
        self.assertEqual(ctx.exception.reason, "network error (ValueError)")
        self.assertNotIn(token, str(ctx.exception))


class DurableStoreStdinFallbackTest(unittest.TestCase):
    def test_read_stdin_limited_supports_text_stream_without_buffer(self) -> None:
        stream = io.StringIO('{"type":"agent_failed","title":"t"}')
        with mock.patch.object(durable_store.sys, "stdin", stream):
            self.assertEqual(
                durable_store._read_stdin_limited(),
                '{"type":"agent_failed","title":"t"}',
            )

    def test_read_stdin_limited_rejects_oversized_text_stream(self) -> None:
        stream = io.StringIO("x" * (durable_store.MAX_EVENT_BYTES + 1))
        with mock.patch.object(durable_store.sys, "stdin", stream):
            with self.assertRaises(durable_store.DurableStoreError):
                durable_store._read_stdin_limited()


if __name__ == "__main__":
    unittest.main()
