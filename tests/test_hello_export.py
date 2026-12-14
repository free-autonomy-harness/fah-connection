"""hello-export: эталонный модуль пишет событие в jsonl и не падает на ошибках."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "modules" / "hello-export"))

from hello_export import events  # noqa: E402

EVENT = {"type": "daily_digest", "title": "daily", "id": "daily-1"}


class HelloExportTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "nested" / "export.jsonl"

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_consume_appends_jsonl_to_configured_path(self) -> None:
        with mock.patch.dict(os.environ, {events.OUT_ENV: str(self.path)}, clear=False):
            self.assertTrue(events.consume(EVENT))
            self.assertTrue(events.consume(dict(EVENT, title="second")))
        lines = self.path.read_text(encoding="utf-8").splitlines()
        self.assertEqual([json.loads(line)["title"] for line in lines], ["daily", "second"])

    def test_consume_reports_write_error_as_false(self) -> None:
        directory = Path(self.tempdir.name) / "directory"
        directory.mkdir()
        with mock.patch.dict(os.environ, {events.OUT_ENV: str(directory)}, clear=False):
            self.assertFalse(events.consume(EVENT))

    def test_healthcheck_checks_export_directory(self) -> None:
        with mock.patch.dict(os.environ, {events.OUT_ENV: str(self.path)}, clear=False):
            self.assertTrue(events.healthcheck())
            # healthcheck ничего не создаёт.
            self.assertFalse(self.path.parent.exists())
        blocker = Path(self.tempdir.name) / "blocker"
        blocker.write_text("x", encoding="utf-8")
        with mock.patch.dict(
            os.environ, {events.OUT_ENV: str(blocker / "out.jsonl")}, clear=False
        ):
            self.assertFalse(events.healthcheck())

    def test_main_reads_event_from_stdin(self) -> None:
        with mock.patch.dict(os.environ, {events.OUT_ENV: str(self.path)}, clear=False), \
             mock.patch.object(sys, "stdin", StringIO(json.dumps(EVENT))):
            self.assertEqual(events.main([]), 0)
        self.assertEqual(json.loads(self.path.read_text(encoding="utf-8"))["id"], "daily-1")

    def test_main_healthcheck_mode(self) -> None:
        with mock.patch.dict(os.environ, {events.OUT_ENV: str(self.path)}, clear=False):
            self.assertEqual(events.main(["--healthcheck"]), 0)

    def test_main_invalid_event_is_fail_closed(self) -> None:
        with mock.patch.object(sys, "stdin", StringIO("[]")):
            self.assertEqual(events.main([]), 2)
        with mock.patch.object(sys, "stdin", StringIO("not-json")):
            self.assertEqual(events.main([]), 2)


if __name__ == "__main__":
    unittest.main()
