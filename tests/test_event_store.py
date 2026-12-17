"""Проверки JSONL event-store и канонического id события."""
from __future__ import annotations

import fcntl
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

from fah_connection.event_store import (
    EVENT_FIELDS,
    SCHEMA,
    EventStore,
    EventStoreError,
    EventValidationError,
    normalize_event,
)

from support import ROOT

SCHEMA_PATH = ROOT / "fah_connection" / "event_store.schema.json"


class NormalizeEventTest(unittest.TestCase):
    def test_schema_defaults_whitelist_and_canonical_id(self) -> None:
        event = normalize_event(
            {
                "type": " daily_digest ",
                "title": " FAH daily ",
                "id": 42,
                "run_id": "run-7",
                "TELEGRAM_BOT_TOKEN": "must-not-be-stored",
                "unexpected": {"value": "must-not-be-stored"},
            },
            received_at="2026-01-02T03:04:05.000Z",
        )
        self.assertEqual(
            event,
            {
                "schema": "fah-event/v1",
                "type": "daily_digest",
                "title": "FAH daily",
                "detail": "",
                "url": "",
                "received_at": "2026-01-02T03:04:05.000Z",
                "source": "repository_dispatch",
                "id": "42",
                "run_id": "run-7",
            },
        )
        self.assertNotIn("must-not-be-stored", json.dumps(event))

    def test_missing_id_is_derived_from_run_id(self) -> None:
        event = normalize_event(
            {"type": "daily_digest", "title": "daily", "run_id": "1001"},
            received_at="2026-01-02T03:04:05.000Z",
        )
        self.assertEqual(event["id"], "run:1001:daily_digest")

    def test_missing_id_and_run_id_use_canonical_sha256(self) -> None:
        payload = {"type": "daily_digest", "title": "daily", "source": "daily"}
        first = normalize_event(payload, received_at="2026-01-02T03:04:05.000Z")
        second = normalize_event(payload, received_at="2026-01-03T00:00:00.000Z")
        self.assertTrue(first["id"].startswith("sha256:"))
        self.assertEqual(len(first["id"]), len("sha256:") + 64)
        # received_at и прочие поля не входят в канонический id.
        self.assertEqual(first["id"], second["id"])
        changed = normalize_event(dict(payload, title="other"))
        self.assertNotEqual(first["id"], changed["id"])

    def test_known_secret_values_and_query_tokens_are_redacted(self) -> None:
        event = normalize_event(
            {
                "type": "daily_digest",
                "title": "daily",
                "detail": "leaked super-secret-value",
                "url": "https://example.com/cb?token=abc123&x=1",
            },
            secret_values=["super-secret-value"],
            received_at="2026-01-02T03:04:05.000Z",
        )
        self.assertNotIn("super-secret-value", json.dumps(event))
        self.assertEqual(event["detail"], "leaked ***")
        self.assertEqual(event["url"], "https://example.com/cb?token=***&x=1")

    def test_invalid_payload_is_rejected(self) -> None:
        invalid = (
            [],
            {},
            {"type": "daily", "title": ""},
            {"type": "", "title": "title"},
            {"type": "daily", "title": "title", "detail": {}},
            {"type": "daily", "title": "title", "id": True},
        )
        for payload in invalid:
            with self.subTest(payload=payload), self.assertRaises(EventValidationError):
                normalize_event(payload)  # type: ignore[arg-type]

    def test_schema_marker_is_emitted_and_foreign_schema_rejected(self) -> None:
        event = normalize_event({"schema": SCHEMA, "type": "daily_digest", "title": "daily"})
        self.assertEqual(event["schema"], SCHEMA)
        for schema in ("fah-event/v2", "", 1):
            with self.subTest(schema=schema), self.assertRaises(EventValidationError):
                normalize_event(
                    {"schema": schema, "type": "daily_digest", "title": "daily"}
                )

    def test_producer_id_and_numeric_run_id_are_preserved(self) -> None:
        # GitHub Actions run id приходит числом: он обязан сохраниться строкой.
        event = normalize_event(
            {
                "type": "publish_dispatched",
                "title": "published",
                "id": "publish-43",
                "run_id": 48963025855,
            }
        )
        self.assertEqual(event["id"], "publish-43")
        self.assertEqual(event["run_id"], "48963025855")


class EventContractSchemaTest(unittest.TestCase):
    """Schema-зеркало не расходится с авторитетным валидатором."""

    def setUp(self) -> None:
        self.schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))

    def test_schema_file_mirrors_validator_contract(self) -> None:
        self.assertEqual(self.schema["$schema"], "http://json-schema.org/draft-07/schema#")
        record = self.schema["definitions"]["eventRecord"]
        self.assertFalse(record.get("additionalProperties", True))
        self.assertEqual(set(record["properties"]), set(EVENT_FIELDS))
        for field in ("schema", "type", "title", "id", "received_at"):
            self.assertIn(field, record["required"])
        self.assertEqual(record["properties"]["schema"]["const"], SCHEMA)
        payload = self.schema["definitions"]["clientPayload"]
        self.assertEqual(payload["required"], ["type", "title"])
        self.assertIn("id", payload["properties"])
        self.assertIn("run_id", payload["properties"])
        dispatch = self.schema["definitions"]["harnessEventDispatch"]
        self.assertEqual(dispatch["properties"]["event_type"]["const"], "harness-event")

    def test_normalized_event_keys_are_the_schema_whitelist(self) -> None:
        event = normalize_event(
            {
                "type": "daily_digest",
                "title": "daily",
                "detail": "done",
                "url": "https://example.com/run/1",
                "source": "daily",
                "id": "event-1",
                "run_id": 1001,
            }
        )
        self.assertEqual(set(event), set(EVENT_FIELDS))


class EventStoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "nested" / "events.jsonl"
        self.store = EventStore(self.path)
        self.payload = {
            "type": "publish_dispatched",
            "title": "published",
            "detail": "ok",
            "url": "https://example.com/run/1",
            "source": "daily",
            "id": "event-1",
            "run_id": "run-1",
            "secret": "must-not-be-stored",
        }

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_append_writes_one_valid_json_object_per_line(self) -> None:
        result = self.store.append(self.payload, received_at="2026-01-02T03:04:05.000Z")
        self.assertTrue(result.appended)
        lines = self.path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 1)
        stored = json.loads(lines[0])
        self.assertEqual(stored["type"], "publish_dispatched")
        self.assertEqual(stored["title"], "published")
        self.assertEqual(stored["detail"], "ok")
        self.assertEqual(stored["url"], "https://example.com/run/1")
        self.assertEqual(stored["received_at"], "2026-01-02T03:04:05.000Z")
        self.assertEqual(stored["source"], "daily")
        self.assertEqual(stored["id"], "event-1")
        self.assertEqual(stored["run_id"], "run-1")
        self.assertNotIn("secret", stored)
        self.assertNotIn("must-not-be-stored", self.path.read_text(encoding="utf-8"))

    def test_repeat_id_is_idempotent_and_does_not_replace_original(self) -> None:
        first = self.store.append(self.payload)
        repeated_payload = dict(self.payload, title="changed")
        repeated = self.store.append(repeated_payload)
        self.assertTrue(first.appended)
        self.assertFalse(repeated.appended)
        self.assertEqual(repeated.event["title"], "published")
        self.assertEqual(len(self.store.read_events()), 1)

    def test_run_id_is_fallback_identity_and_different_run_appends(self) -> None:
        without_id = dict(self.payload)
        del without_id["id"]
        first = self.store.append(without_id)
        self.assertTrue(first.appended)
        self.assertEqual(first.event["id"], "run:run-1:publish_dispatched")
        self.assertFalse(self.store.append(without_id).appended)
        self.assertTrue(self.store.append(dict(without_id, run_id="run-2")).appended)
        self.assertEqual(len(self.store.read_events()), 2)

    def test_legacy_record_without_schema_stays_readable_and_dedupes(self) -> None:
        # Записи старого writer'а (без schema) не переписываются и не ломают дедуп.
        legacy = {
            "type": "daily_digest",
            "title": "daily",
            "detail": "",
            "url": "",
            "received_at": "2026-01-02T03:04:05.000Z",
            "source": "daily",
            "id": "run:1001:daily_digest",
            "run_id": "1001",
        }
        self.path.parent.mkdir(parents=True)
        self.path.write_text(json.dumps(legacy) + "\n", encoding="utf-8")
        repeated = self.store.append(
            {"type": "daily_digest", "title": "daily", "source": "daily", "run_id": "1001"}
        )
        self.assertFalse(repeated.appended)
        self.assertEqual(repeated.event, legacy)
        self.assertEqual(self.store.read_events(), [legacy])

    def test_event_without_identifier_is_deduplicated_by_canonical_id(self) -> None:
        payload = {"type": "daily_digest", "title": "one"}
        first = self.store.append(payload)
        second = self.store.append(dict(payload, detail=""))
        self.assertTrue(first.appended)
        self.assertFalse(second.appended)
        self.assertEqual(first.event["id"], second.event["id"])
        self.assertEqual(len(self.store.read_events()), 1)
        # Разный контент — другое событие.
        self.assertTrue(self.store.append(dict(payload, title="two")).appended)
        self.assertEqual(len(self.store.read_events()), 2)

    def test_invalid_payload_does_not_change_store(self) -> None:
        self.store.append(self.payload)
        before = self.path.read_bytes()
        with self.assertRaises(EventValidationError):
            self.store.append({"type": "broken"})
        self.assertEqual(self.path.read_bytes(), before)

    def test_invalid_jsonl_is_reported_instead_of_becoming_valid_output(self) -> None:
        self.path.parent.mkdir(parents=True)
        self.path.write_text("not-json\n", encoding="utf-8")
        with self.assertRaises(EventStoreError):
            self.store.read_events()
        with self.assertRaises(EventStoreError):
            self.store.append(self.payload)


APPEND_SCRIPT = """\
import sys

from fah_connection.event_store import EventStore

store = EventStore(sys.argv[1])
prefix = sys.argv[2]
for index in range(10):
    store.append(
        {"type": "publish_dispatched", "title": f"{prefix}-{index}", "source": "multiprocess"}
    )
"""

READ_SCRIPT = """\
import sys

from fah_connection.event_store import EventStore

print(len(EventStore(sys.argv[1]).read_events()), flush=True)
"""


class EventStoreDurabilityTest(unittest.TestCase):
    """flock/fsync, read-during-append, recovery частичной строки и UTF-8."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "nested" / "events.jsonl"
        self.store = EventStore(self.path)
        self.payload = {
            "type": "publish_dispatched",
            "title": "published",
            "id": "event-1",
        }

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_concurrent_processes_append_without_corruption(self) -> None:
        workers = [
            subprocess.Popen(
                [sys.executable, "-c", APPEND_SCRIPT, str(self.path), f"worker-{number}"],
                cwd=str(ROOT),
            )
            for number in range(4)
        ]
        for worker in workers:
            self.assertEqual(worker.wait(timeout=120), 0)
        events = self.store.read_events()
        self.assertEqual(len(events), 40)
        self.assertEqual(len({event["id"] for event in events}), 40)
        for line in self.path.read_text(encoding="utf-8").splitlines():
            self.assertIsInstance(json.loads(line), dict)

    def test_append_fsyncs_file_and_new_directory(self) -> None:
        with mock.patch("fah_connection.event_store.os.fsync", wraps=os.fsync) as fsync:
            self.store.append(self.payload)
        # Минимум: fsync самого файла и fsync каталога после создания.
        self.assertGreaterEqual(fsync.call_count, 2)
        self.assertEqual(len(self.store.read_events()), 1)

    def test_partial_last_line_is_quarantined_and_recovered(self) -> None:
        self.path.parent.mkdir(parents=True)
        kept = json.dumps({"type": "daily_digest", "title": "kept", "id": "kept-1"})
        partial = '{"type": "daily_digest", "title": "tor'
        self.path.write_text(f"{kept}\n{partial}", encoding="utf-8")
        stderr = io.StringIO()
        with mock.patch("fah_connection.event_store.os.fsync", wraps=os.fsync) as fsync, \
             redirect_stderr(stderr):
            result = self.store.append(self.payload)
        self.assertTrue(result.appended)
        # Карантин, truncate и append фиксируются на диск.
        self.assertGreaterEqual(fsync.call_count, 3)
        self.assertEqual(
            [event["id"] for event in self.store.read_events()], ["kept-1", "event-1"]
        )
        quarantine = Path(str(self.path) + ".quarantine")
        self.assertEqual(quarantine.read_text(encoding="utf-8"), partial + "\n")
        self.assertIn("partial last line", stderr.getvalue())

    def test_complete_last_line_without_newline_gets_separator(self) -> None:
        self.path.parent.mkdir(parents=True)
        kept = json.dumps({"type": "daily_digest", "title": "kept", "id": "kept-1"})
        self.path.write_text(kept, encoding="utf-8")
        self.store.append(self.payload)
        self.assertEqual(
            [event["id"] for event in self.store.read_events()], ["kept-1", "event-1"]
        )
        content = self.path.read_text(encoding="utf-8")
        self.assertTrue(content.startswith(kept + "\n{"))
        self.assertFalse((self.path.parent / "events.jsonl.quarantine").exists())

    def test_read_waits_for_writer_lock(self) -> None:
        self.store.append(self.payload)
        with self.path.open("a+b") as writer:
            fcntl.flock(writer.fileno(), fcntl.LOCK_EX)
            try:
                writer.write(b'{"type": "daily_digest", "title": "in-flight"')
                writer.flush()
                reader = subprocess.Popen(
                    [sys.executable, "-c", READ_SCRIPT, str(self.path)],
                    cwd=str(ROOT),
                    stdout=subprocess.PIPE,
                    text=True,
                )
                try:
                    time.sleep(0.5)
                    # LOCK_SH ждёт LOCK_EX: читатель не видит недописанную строку.
                    self.assertIsNone(reader.poll(), "reader must block while writer holds LOCK_EX")
                    writer.write(b', "id": "in-flight-1"}\n')
                    writer.flush()
                    os.fsync(writer.fileno())
                finally:
                    fcntl.flock(writer.fileno(), fcntl.LOCK_UN)
                stdout, _ = reader.communicate(timeout=60)
                self.assertEqual(reader.returncode, 0)
                self.assertEqual(stdout.strip(), "2")
            finally:
                fcntl.flock(writer.fileno(), fcntl.LOCK_UN)

    def test_invalid_utf8_is_reported_as_event_store_error(self) -> None:
        self.path.parent.mkdir(parents=True)
        self.path.write_bytes(b'{"type": "daily_digest", "title": "\xff\xfe"}\n')
        with self.assertRaises(EventStoreError) as caught:
            self.store.read_events()
        self.assertNotIsInstance(caught.exception, UnicodeDecodeError)
        self.assertIsInstance(caught.exception.__cause__, UnicodeDecodeError)
        with self.assertRaises(EventStoreError):
            self.store.append(self.payload)


if __name__ == "__main__":
    unittest.main()
