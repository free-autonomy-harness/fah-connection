"""Ограниченное чтение stdin в console: лимит, fail-closed, без эха содержимого.

Эталон контракта: bus._read_event_file (MAX_EVENT_FILE_BYTES) и
stdio.read_event_stdin (PR #26). Отдельный файл: tests/test_console_view.py
не трогается (его зона вне этого PR).
"""
from __future__ import annotations

import io
import json
import sys
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from fah_connection.console import (  # noqa: E402
    MAX_STDIN_EVENT_BYTES,
    StdinEventTooLarge,
    read_stdin_event,
    main as console_main,
)

EVENT = {"id": "console-stdin-1", "type": "daily_digest", "title": "bounded console stdin"}


class ConsoleStdinLimitTest(unittest.TestCase):
    def test_default_limit_matches_kernel_constant_value(self) -> None:
        self.assertEqual(MAX_STDIN_EVENT_BYTES, 1024 * 1024)

    def test_valid_event_under_limit_passes_unchanged(self) -> None:
        raw = json.dumps(EVENT, ensure_ascii=False)
        with mock.patch.object(sys, "stdin", StringIO(raw)):
            event = read_stdin_event()
        self.assertEqual(event, EVENT)

    def test_event_with_whitespace_is_trimmed(self) -> None:
        raw = "  \n" + json.dumps(EVENT) + "\n  "
        with mock.patch.object(sys, "stdin", StringIO(raw)):
            self.assertEqual(read_stdin_event(), EVENT)

    def test_empty_stdin_is_none(self) -> None:
        with mock.patch.object(sys, "stdin", StringIO("")):
            self.assertIsNone(read_stdin_event())

    def test_whitespace_only_stdin_is_none(self) -> None:
        with mock.patch.object(sys, "stdin", StringIO(" \n\t ")):
            self.assertIsNone(read_stdin_event())

    def test_boundary_exactly_limit_is_accepted(self) -> None:
        # Ровно 1 MiB символов, валидный JSON: принимается.
        payload = '{"title":"' + "x" * (MAX_STDIN_EVENT_BYTES - 12) + '"}'
        self.assertEqual(len(payload), MAX_STDIN_EVENT_BYTES)
        stdout = StringIO()
        with mock.patch.object(sys, "stdin", StringIO(payload)), redirect_stdout(stdout):
            code = console_main([])
        self.assertEqual(code, 0)
        self.assertIn("[event]", stdout.getvalue())

    def test_oversized_stdin_is_rejected(self) -> None:
        # 1 MiB + 1 символ: отказ до парсинга, фиксированное сообщение, без эха.
        payload = '{"title":"' + "x" * (MAX_STDIN_EVENT_BYTES - 12 + 1) + '"}'
        with mock.patch.object(sys, "stdin", StringIO(payload)):
            with self.assertRaises(StdinEventTooLarge) as ctx:
                read_stdin_event()
        message = str(ctx.exception)
        self.assertIn("fail-closed", message)
        self.assertIn(str(MAX_STDIN_EVENT_BYTES), message)
        # Сообщение не содержит содержимое события: только причина и лимит.
        self.assertNotIn("xxxx", message)

    def test_oversized_via_main_exits_like_invalid_input(self) -> None:
        payload = "y" * (MAX_STDIN_EVENT_BYTES + 1)
        stderr = StringIO()
        stdout = StringIO()
        with mock.patch.object(sys, "stdin", StringIO(payload)), \
             redirect_stdout(stdout), \
             mock.patch.object(sys, "stderr", stderr):
            code = console_main([])
        self.assertEqual(code, 2)
        self.assertIn("fail-closed", stderr.getvalue())
        self.assertNotIn("yyyy", stderr.getvalue())
        self.assertEqual(stdout.getvalue(), "")

    def test_memory_is_bounded_on_oversized_input(self) -> None:
        # Читается не больше limit+1 символов: гигантский вход не потребляется
        # целиком; фейковый поток фиксирует запрошенный размер.
        requested: list[int] = []

        class BoundedStream:
            def isatty(self) -> bool:
                return False

            def read(self, size: int = -1) -> str:
                requested.append(size)
                return ""

        with mock.patch.object(sys, "stdin", BoundedStream()):
            self.assertIsNone(read_stdin_event())
        self.assertEqual(requested, [MAX_STDIN_EVENT_BYTES + 1])

    def test_surrogate_title_is_rejected_without_traceback(self) -> None:
        raw = '{"type":"daily_digest","title":"\\ud800"}'
        stderr = StringIO()
        stdout = StringIO()
        with mock.patch.object(sys, "stdin", StringIO(raw)), \
             redirect_stdout(stdout), \
             mock.patch.object(sys, "stderr", stderr):
            code = console_main([])
        self.assertEqual(code, 2)
        self.assertIn("UTF-8", stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())
        self.assertEqual(stdout.getvalue(), "")

    def test_tty_stdin_is_none_without_read(self) -> None:
        class TtyStream:
            def isatty(self) -> bool:
                return True

            def read(self, size: int = -1) -> str:
                raise AssertionError("tty stdin must not be read")

        with mock.patch.object(sys, "stdin", TtyStream()):
            self.assertIsNone(read_stdin_event())


if __name__ == "__main__":
    unittest.main()
