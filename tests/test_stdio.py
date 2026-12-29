"""Ограниченное чтение stdin: лимит размера, fail-closed, без эха содержимого."""
from __future__ import annotations

import io
import json
import sys
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from fah_connection.stdio import (  # noqa: E402
    DEFAULT_STDIN_LIMIT,
    StdinEventTooLarge,
    read_event_stdin,
)

EVENT = {"id": "stdin-1", "type": "daily_digest", "title": "bounded stdin"}


class ReadEventStdinTest(unittest.TestCase):
    def test_normal_event_passes(self) -> None:
        raw = json.dumps(EVENT, ensure_ascii=False)
        with mock.patch.object(sys, "stdin", io.StringIO(raw)):
            self.assertEqual(read_event_stdin(), raw)

    def test_normal_event_strips_whitespace(self) -> None:
        with mock.patch.object(sys, "stdin", io.StringIO("  \n" + json.dumps(EVENT) + "\n")):
            self.assertEqual(read_event_stdin(), json.dumps(EVENT))

    def test_empty_stdin_is_empty_string(self) -> None:
        with mock.patch.object(sys, "stdin", io.StringIO("")):
            self.assertEqual(read_event_stdin(), "")

    def test_none_stream_is_skip_not_stdin(self) -> None:
        # Явный None = "потока нет" -> skip, без обращения к sys.stdin.
        with mock.patch.object(sys, "stdin", io.StringIO(json.dumps(EVENT))):
            self.assertEqual(read_event_stdin(None), "")

    def test_default_limit_matches_kernel_constant_value(self) -> None:
        self.assertEqual(DEFAULT_STDIN_LIMIT, 1024 * 1024)

    def test_oversized_text_stream_is_rejected(self) -> None:
        big = "x" * (DEFAULT_STDIN_LIMIT + 1)
        with mock.patch.object(sys, "stdin", io.StringIO(big)):
            with self.assertRaises(StdinEventTooLarge) as ctx:
                read_event_stdin()
        message = str(ctx.exception)
        self.assertIn("fail-closed", message)
        # Сообщение не содержит содержимое события: только причина и лимит.
        self.assertNotIn("xxxx", message)

    def test_oversized_binary_stream_is_rejected(self) -> None:
        big = b"x" * (DEFAULT_STDIN_LIMIT + 1)
        stream = io.TextIOWrapper(io.BytesIO(big), encoding="utf-8")
        with self.assertRaises(StdinEventTooLarge):
            read_event_stdin(stream)

    def test_binary_layer_is_preferred_over_text(self) -> None:
        payload = json.dumps(EVENT, ensure_ascii=False).encode("utf-8")
        stream = io.TextIOWrapper(io.BytesIO(payload), encoding="utf-8")
        self.assertEqual(read_event_stdin(stream), payload.decode("utf-8"))

    def test_custom_limit_boundary_passes(self) -> None:
        payload = "y" * 40
        with mock.patch.object(sys, "stdin", io.StringIO(payload)):
            self.assertEqual(read_event_stdin(limit=40), payload)
        with mock.patch.object(sys, "stdin", io.StringIO(payload)):
            with self.assertRaises(StdinEventTooLarge):
                read_event_stdin(limit=39)

    def test_invalid_utf8_is_value_error(self) -> None:
        stream = io.TextIOWrapper(io.BytesIO(b"\xff\xfe{\x00}"), encoding="utf-8")
        with self.assertRaises(ValueError) as ctx:
            read_event_stdin(stream)
        self.assertNotIsInstance(ctx.exception, StdinEventTooLarge)

    def test_memory_is_bounded_on_oversized_binary_input(self) -> None:
        # Читается не больше limit+1 байт: подменяем stream фейком с .buffer и
        # фиксируем запрошенный размер - гигантский вход не потребляется целиком.
        requested: list[int] = []

        class BoundedProbe:
            buffer: Any = None

            def isatty(self) -> bool:
                return False

            def read(self, size: int = -1) -> str:
                return ""

        class BoundedBinary:
            def read(self, size: int = -1) -> bytes:
                requested.append(size)
                return b""

        stream = BoundedProbe()
        stream.buffer = BoundedBinary()
        self.assertEqual(read_event_stdin(stream, limit=100), "")
        self.assertEqual(requested, [101])

    def test_non_standard_stream_without_buffer_falls_back(self) -> None:
        event_json = json.dumps(EVENT)

        class TextOnlyStream:
            def isatty(self) -> bool:
                return False

            def read(self, size: int = -1) -> str:
                return event_json

        self.assertEqual(read_event_stdin(TextOnlyStream()), event_json)


if __name__ == "__main__":
    unittest.main()
