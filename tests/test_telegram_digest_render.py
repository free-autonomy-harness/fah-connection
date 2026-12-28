"""telegram-digest render safety: UTF-16 лимит Telegram и NaN/Inf в state."""
from __future__ import annotations

import contextlib
import io
import itertools
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "modules" / "telegram-digest"))

from connectors.telegram import send  # noqa: E402
from telegram_digest import digest, render, state  # noqa: E402

TOKEN = "unit-test-token"
CHAT_ID = "unit-test-chat"
_IDS = itertools.count()


def utf16_len(text: str) -> int:
    return len(text.encode("utf-16-le", "surrogatepass")) // 2


class FakeSender:
    def __init__(self, results: list[bool] | None = None) -> None:
        self.calls: list[dict] = []
        self.results = list(results or [])

    def __call__(self, token: str, chat_id: str, text: str, **kwargs) -> bool:
        self.calls.append({"token": token, "chat_id": chat_id, "text": text, **kwargs})
        return self.results.pop(0) if self.results else True


def make_event(kind: str = "agent_failed", *, event_id: str | None = None, **overrides):
    event = {
        "id": event_id or f"{kind}-{next(_IDS)}",
        "type": kind,
        "title": f"{kind} title",
        "detail": "",
        "url": "",
        "source": "harness",
        "received_at": "2026-12-19T10:00:00.000Z",
    }
    event.update(overrides)
    return event


@contextlib.contextmanager
def digest_env(**extra):
    with tempfile.TemporaryDirectory() as directory:
        env = {
            "TMPDIR": directory,
            "TELEGRAM_BOT_TOKEN": TOKEN,
            "TELEGRAM_CHAT_ID": CHAT_ID,
        }
        env.update(extra)
        with mock.patch.dict(os.environ, env, clear=False):
            yield Path(directory)


class Utf16TruncateTest(unittest.TestCase):
    def test_utf16_units_counts_astral_as_two(self) -> None:
        self.assertEqual(render.utf16_units("abc"), 3)
        self.assertEqual(render.utf16_units("😀"), 2)
        self.assertEqual(render.utf16_units("😀a"), 3)

    def test_astral_titles_are_truncated_to_utf16_limit(self) -> None:
        # 5 pending с эмодзи: в code points ~2500, в UTF-16 units ~5000 > 3900.
        pending = [
            state.summary(
                make_event(
                    "agent_failed",
                    event_id=f"emoji-{index}",
                    title="😀" * 500,
                )
            )
            for index in range(5)
        ]
        text = render.render_digest(pending, window_started=0.0, now=3600.0)
        # В code points исходник < 3900, но в UTF-16 units > 3900: обрезка обязана
        # сработать по UTF-16 метрике.
        self.assertLessEqual(utf16_len(text), send.MAX_TEXT_LENGTH)
        # До фикса было бы > 3900 units: полный текст 5*500 эмодзи ~5000 units.
        self.assertTrue(text.endswith("…"))

    def test_utf16_limit_is_reached_by_astral_text(self) -> None:
        # 2000 эмодзи = 4000 units > 3900: остаток 1949 эмодзи = 3898 + '…' = 3899.
        result = render._truncate("😀" * 2000, send.MAX_TEXT_LENGTH)
        self.assertEqual(utf16_len(result), 3899)
        self.assertTrue(result.endswith("…"))
        # 1950 эмодзи = 3900 units — уже помещается без обрезки только при ≤.
        self.assertEqual(utf16_len(render._truncate("😀" * 1950, send.MAX_TEXT_LENGTH)), 3900)

    def test_astral_truncate_direct_limits(self) -> None:
        text = "😀" * 100
        for limit in (1, 2, 3, 10, 101, 199):
            with self.subTest(limit=limit):
                result = render._truncate(text, limit)
                self.assertLessEqual(utf16_len(result), limit)
                self.assertTrue(result.endswith("…"))
        self.assertEqual(render._truncate(text, 200), text)
        # Нечётный бюджет: 2 эмодзи = 4 units + '…' = 5.
        self.assertEqual(render._truncate(text, 5), "😀😀…")
        self.assertEqual(render._truncate(text, 1), "…")
        self.assertEqual(render._truncate(text, 0), "")

    def test_ascii_truncation_is_unchanged(self) -> None:
        self.assertEqual(render._truncate("first line\nsecond line", 15), "first line…")
        self.assertEqual(render._truncate("alpha beta gamma", 12), "alpha beta…")
        self.assertEqual(render._truncate("abcdefghij", 5), "abcd…")
        self.assertEqual(render._truncate("abc", 10), "abc")

    def test_astral_digest_keeps_valid_markdown_markers(self) -> None:
        pending = [
            state.summary(make_event("daily_digest", title="😀*_[x](y)~` " * 100))
            for _ in range(5)
        ]
        text = render.render_digest(pending, window_started=0.0, now=3600.0)
        self.assertLessEqual(utf16_len(text), send.MAX_TEXT_LENGTH)


class BadTimestampRenderTest(unittest.TestCase):
    def test_non_finite_and_huge_timestamps_raise_value_error(self) -> None:
        pending = [state.summary(make_event("daily_digest"))]
        for value in (float("nan"), float("inf"), float("-inf"), 1e300, -1e300):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    render.render_digest(pending, window_started=value, now=3600.0)
                with self.assertRaises(ValueError):
                    render.render_digest(pending, window_started=0.0, now=value)

    def test_normal_window_still_renders(self) -> None:
        pending = [state.summary(make_event("daily_digest"))]
        text = render.render_digest(pending, window_started=0.0, now=3600.0)
        self.assertIn("00:00", text)
        self.assertIn("01:00", text)


class InjectedStateTimestampTest(unittest.TestCase):
    def _write_raw_state(self, payload: str) -> None:
        path = state.state_path(CHAT_ID)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(payload, encoding="utf-8")

    def test_consume_with_nan_window_started_does_not_crash(self) -> None:
        # JSON допускает NaN/Infinity литералы; _parse (state.py) их не ловит.
        for literal in ("NaN", "Infinity", "-Infinity", "1e400"):
            with self.subTest(literal=literal):
                with digest_env():
                    self._write_raw_state(
                        '{"version":1,"window_started":%s,"pending":[],"seen":{}}'
                        % literal
                    )
                    sender = FakeSender()
                    result = digest.consume(
                        make_event("daily_digest", event_id="nan-1"),
                        now=3600.0,
                        sender=sender,
                    )
                    self.assertTrue(result)
                    self.assertEqual(len(sender.calls), 1)
                    saved = json.loads(
                        state.state_path(CHAT_ID).read_text(encoding="utf-8")
                    )
                    self.assertEqual(saved["window_started"], 3600.0)
                    self.assertTrue(saved["window_started"] == saved["window_started"])
                    self.assertEqual(saved["pending"], [])

    def test_queued_event_with_nan_window_started_is_bounded_and_saved(self) -> None:
        with digest_env():
            self._write_raw_state(
                '{"version":1,"window_started":NaN,"pending":[],"seen":{}}'
            )
            sender = FakeSender()
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                result = digest.consume(
                    make_event("agent_failed", event_id="nan-q"), now=10.0, sender=sender
                )
            self.assertTrue(result)
            self.assertEqual(sender.calls, [])
            saved = json.loads(state.state_path(CHAT_ID).read_text(encoding="utf-8"))
            self.assertEqual(saved["window_started"], 10.0)
            self.assertEqual(len(saved["pending"]), 1)
            self.assertNotIn("NaN", state.state_path(CHAT_ID).read_text(encoding="utf-8"))

    def test_render_failure_is_fail_closed_skip_and_keeps_pending(self) -> None:
        with digest_env():
            sender = FakeSender()
            stderr = io.StringIO()
            with mock.patch.object(
                render, "render_digest", side_effect=OverflowError("boom")
            ), contextlib.redirect_stderr(stderr):
                result = digest.consume(
                    make_event("daily_digest", event_id="rf-1"), now=100.0, sender=sender
                )
            self.assertFalse(result)
            self.assertEqual(sender.calls, [])
            self.assertNotIn("Traceback", stderr.getvalue())
            document = json.loads(state.state_path(CHAT_ID).read_text(encoding="utf-8"))
            self.assertEqual([item["id"] for item in document["pending"]], ["rf-1"])
            self.assertNotIn("rf-1", document["seen"])


if __name__ == "__main__":
    unittest.main()
