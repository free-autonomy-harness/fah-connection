"""Проверки JSONL event-store и канонического id события."""
from __future__ import annotations

import fcntl
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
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
    event_identity,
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
                "run_id": "007",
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
                "run_id": "7",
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
        legacy = self.schema["definitions"]["legacyEventRecord"]
        self.assertFalse(legacy.get("additionalProperties", True))
        self.assertIn("not", legacy)
        self.assertEqual(legacy["required"], ["type", "title"])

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
            "run_id": "1",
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
        self.assertEqual(stored["run_id"], "1")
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
        self.assertEqual(first.event["id"], "run:1:publish_dispatched")
        self.assertFalse(self.store.append(without_id).appended)
        self.assertTrue(self.store.append(dict(without_id, run_id="2")).appended)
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

    def test_quarantine_failure_does_not_abort_append(self) -> None:
        self.path.parent.mkdir(parents=True)
        kept = json.dumps({"type": "daily_digest", "title": "kept", "id": "kept-1"})
        partial = '{"type": "daily_digest", "title": "tor'
        self.path.write_text(f"{kept}\n{partial}", encoding="utf-8")
        stderr = io.StringIO()
        real_open = os.open
        quarantine_calls: list[str] = []

        def selective_open(target, *args, **kwargs):
            if str(target).endswith(".quarantine"):
                quarantine_calls.append(str(target))
                raise OSError("quarantine denied")
            return real_open(target, *args, **kwargs)

        with mock.patch("fah_connection.event_store.os.open", side_effect=selective_open), \
             redirect_stderr(stderr):
            # Сбой только на файле карантина; сам store открывается как обычно.
            result = self.store.append(self.payload)
        self.assertEqual(len(quarantine_calls), 1)
        self.assertTrue(result.appended)
        self.assertEqual(
            [event["id"] for event in self.store.read_events()], ["kept-1", "event-1"]
        )
        self.assertFalse(Path(str(self.path) + ".quarantine").exists())
        self.assertIn("partial last line", stderr.getvalue())
        self.assertIn("quarantine unavailable", stderr.getvalue())

    def test_quarantined_symlink_not_followed(self) -> None:
        self.path.parent.mkdir(parents=True)
        kept = json.dumps({"type": "daily_digest", "title": "kept", "id": "kept-1"})
        partial = '{"type": "daily_digest", "title": "tor'
        self.path.write_text(f"{kept}\n{partial}", encoding="utf-8")
        victim = self.path.parent / "victim.txt"
        victim.write_text("untouched\n", encoding="utf-8")
        os.symlink(victim, Path(str(self.path) + ".quarantine"))
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            result = self.store.append(self.payload)
        self.assertTrue(result.appended)
        self.assertEqual(victim.read_text(encoding="utf-8"), "untouched\n")
        self.assertEqual(
            [event["id"] for event in self.store.read_events()], ["kept-1", "event-1"]
        )
        self.assertIn("quarantine unavailable", stderr.getvalue())

    def test_quarantined_fifo_not_written_or_hung(self) -> None:
        self.path.parent.mkdir(parents=True)
        kept = json.dumps({"type": "daily_digest", "title": "kept", "id": "kept-1"})
        partial = '{"type": "daily_digest", "title": "tor'
        self.path.write_text(f"{kept}\n{partial}", encoding="utf-8")
        fifo = Path(str(self.path) + ".quarantine")
        os.mkfifo(fifo)
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            result = self.store.append(self.payload)
        self.assertTrue(result.appended)
        self.assertTrue(fifo.exists())
        self.assertIn("quarantine unavailable", stderr.getvalue())

    def test_quarantine_write_failure_does_not_abort_append(self) -> None:
        self.path.parent.mkdir(parents=True)
        kept = json.dumps({"type": "daily_digest", "title": "kept", "id": "kept-1"})
        partial = '{"type": "daily_digest", "title": "tor'
        self.path.write_text(f"{kept}\n{partial}", encoding="utf-8")
        stderr = io.StringIO()
        real_fdopen = os.fdopen

        class FailingHandle:
            def __init__(self, handle):
                self._handle = handle

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                self._handle.close()
                return False

            def write(self, data):
                raise OSError("disk full")

        def fake_fdopen(fd, *args, **kwargs):
            # append открывает store напрямую через os.open/os.read/os.write;
            # os.fdopen в этом пути использует только _quarantine.
            return FailingHandle(real_fdopen(fd, *args, **kwargs))

        with mock.patch("fah_connection.event_store.os.fdopen", fake_fdopen), redirect_stderr(stderr):
            result = self.store.append(self.payload)
        self.assertTrue(result.appended)
        self.assertEqual(
            [event["id"] for event in self.store.read_events()], ["kept-1", "event-1"]
        )
        self.assertIn("partial last line", stderr.getvalue())
        self.assertIn("quarantine unavailable", stderr.getvalue())

    def test_quarantine_success_path_is_byte_identical(self) -> None:
        self.path.parent.mkdir(parents=True)
        kept = json.dumps({"type": "daily_digest", "title": "kept", "id": "kept-1"})
        partial = '{"type": "daily_digest", "title": "tor'
        self.path.write_text(f"{kept}\n{partial}", encoding="utf-8")
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            result = self.store.append(self.payload)
        self.assertTrue(result.appended)
        quarantine = Path(str(self.path) + ".quarantine")
        self.assertEqual(quarantine.read_bytes(), (partial + "\n").encode("utf-8"))
        self.assertIn("quarantined to", stderr.getvalue())
        # Успешный append: ровно две валидные строки, без следов хвоста.
        lines = self.path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 2)
        self.assertEqual(
            [json.loads(line)["id"] for line in lines], ["kept-1", "event-1"]
        )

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

    def test_absent_store_reads_empty_without_creating_it(self) -> None:
        self.assertEqual(self.store.read_events(), [])
        self.assertFalse(self.path.exists())

    @unittest.skipUnless(hasattr(os, "mkfifo"), "mkfifo is POSIX-only")
    def test_fifo_store_is_rejected_without_blocking(self) -> None:
        # open("rb") на FIFO висит навсегда (и append тоже): чтение и запись
        # обязаны отказать fast, как _read_registry/_read_event_file.
        fifo = self.tempdir.name + "/events.fifo"
        os.mkfifo(fifo)
        outcomes: list[BaseException] = []

        def call(target: "callable") -> None:  # type: ignore[valid-type]
            try:
                target()
            except BaseException as exc:  # noqa: BLE001 - фиксируем любой исход
                outcomes.append(exc)

        store = EventStore(fifo)
        for operation in (store.read_events, lambda: store.append(self.payload)):
            outcomes.clear()
            thread = threading.Thread(target=call, args=(operation,), daemon=True)
            thread.start()
            thread.join(5)
            self.assertFalse(thread.is_alive(), f"EventStore blocked on a FIFO: {operation}")
            self.assertEqual(len(outcomes), 1)
            self.assertIsInstance(outcomes[0], EventStoreError)
            self.assertIn("not a regular file", str(outcomes[0]))

    @unittest.skipUnless(os.path.exists("/dev/zero"), "/dev/zero is POSIX-only")
    def test_device_store_is_rejected_as_non_regular(self) -> None:
        # /dev/zero бесконечен: без S_ISREG-гейта read_events() съедает всю память.
        with self.assertRaises(EventStoreError) as caught:
            EventStore("/dev/zero").read_events()
        self.assertIn("not a regular file", str(caught.exception))

    def test_directory_store_is_rejected_as_non_regular(self) -> None:
        # Каталог вместо store: сырой IsADirectoryError недопустим.
        directory = self.tempdir.name + "/events-dir.jsonl"
        os.mkdir(directory)
        with self.assertRaises(EventStoreError) as caught:
            EventStore(directory).read_events()
        self.assertIn("not a regular file", str(caught.exception))
        with self.assertRaises(EventStoreError):
            EventStore(directory).append(self.payload)


def _is_json_type(instance: object, expected: str) -> bool:
    if expected == "object":
        return isinstance(instance, dict)
    if expected == "array":
        return isinstance(instance, list)
    if expected == "string":
        return isinstance(instance, str)
    if expected == "integer":
        return isinstance(instance, int) and not isinstance(instance, bool)
    if expected == "number":
        return isinstance(instance, (int, float)) and not isinstance(instance, bool)
    if expected == "boolean":
        return isinstance(instance, bool)
    if expected == "null":
        return instance is None
    raise AssertionError(f"unsupported JSON type {expected}")


def _schema_errors(instance: object, schema: dict, root: dict, path: str = "$") -> list[str]:
    """Минимальный draft-07 subset, достаточный для event_store.schema.json."""

    if "$ref" in schema:
        target = root
        for part in schema["$ref"][2:].split("/"):
            target = target[part]
        return _schema_errors(instance, target, root, path)
    errors: list[str] = []
    if "oneOf" in schema:
        matches = sum(
            1 for option in schema["oneOf"] if not _schema_errors(instance, option, root, path)
        )
        if matches != 1:
            errors.append(f"{path}: oneOf matched {matches} branches")
    if "not" in schema and not _schema_errors(instance, schema["not"], root, path):
        errors.append(f"{path}: matches forbidden 'not' schema")
    if "const" in schema and instance != schema["const"]:
        errors.append(f"{path}: {instance!r} != const {schema['const']!r}")
    expected = schema.get("type")
    if expected is not None:
        options = expected if isinstance(expected, list) else [expected]
        if not any(_is_json_type(instance, option) for option in options):
            errors.append(f"{path}: {instance!r} is not {expected}")
    if isinstance(instance, dict):
        for key in schema.get("required", []):
            if key not in instance:
                errors.append(f"{path}: missing required {key}")
        properties = schema.get("properties", {})
        for key, value in instance.items():
            if key in properties:
                errors.extend(_schema_errors(value, properties[key], root, f"{path}.{key}"))
            elif schema.get("additionalProperties") is False:
                errors.append(f"{path}: unexpected property {key}")
    if isinstance(instance, str):
        if len(instance) < schema.get("minLength", 0):
            errors.append(f"{path}: shorter than minLength")
        pattern = schema.get("pattern")
        if pattern is not None and re.search(pattern, instance) is None:
            errors.append(f"{path}: {instance!r} does not match {pattern}")
    if isinstance(instance, int) and not isinstance(instance, bool):
        if "minimum" in schema and instance < schema["minimum"]:
            errors.append(f"{path}: {instance} < minimum {schema['minimum']}")
    return errors


class RunIdStrictnessTest(unittest.TestCase):
    """Одно правило run_id для кода, схемы и README: положительное целое."""

    def test_positive_integer_forms_are_accepted_and_canonicalized(self) -> None:
        for value, expected in ((1001, "1001"), ("1001", "1001"), ("001001", "1001"), (1, "1")):
            with self.subTest(value=value):
                event = normalize_event(
                    {"type": "daily_digest", "title": "daily", "run_id": value}
                )
                self.assertEqual(event["run_id"], expected)
                self.assertEqual(event["id"], f"run:{expected}:daily_digest")

    def test_non_positive_or_non_integer_run_id_is_rejected(self) -> None:
        for value in ("abc", "12.5", "1e3", -1, 0, "0", "000", True, False, 1.5, [], {}):
            with self.subTest(value=value), self.assertRaises(EventValidationError):
                normalize_event(
                    {"type": "daily_digest", "title": "daily", "run_id": value}
                )

    def test_empty_run_id_is_absent(self) -> None:
        for value in (None, ""):
            with self.subTest(value=value):
                event = normalize_event(
                    {"type": "daily_digest", "title": "daily", "run_id": value}
                )
                self.assertNotIn("run_id", event)

    def test_large_integer_string_run_id_rejected_cleanly(self) -> None:
        # Python 3.11+: int(строка) > 4300 цифр кидает сырой ValueError мимо
        # EventValidationError: краш CLI вместо отказа «invalid payload».
        with self.subTest(value="9" * 5000), self.assertRaises(EventValidationError):
            normalize_event({"type": "daily_digest", "title": "daily", "run_id": "9" * 5000})

    def test_schema_encodes_the_same_rule(self) -> None:
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        payload = schema["definitions"]["clientPayload"]["properties"]["run_id"]
        record = schema["definitions"]["eventRecord"]["properties"]["run_id"]
        for value in (1001, "1001", "001001"):
            self.assertEqual(_schema_errors(value, payload, schema), [], value)
            self.assertEqual(_schema_errors(str(int(value)), record, schema), [], value)
        for value in ("abc", "12.5", -1, 0, "0", True, 1.5):
            self.assertNotEqual(_schema_errors(value, payload, schema), [], value)


class ReceivedAtValidationTest(unittest.TestCase):
    """received_at: строгий ISO-8601 UTC при записи и чтении."""

    def test_valid_utc_forms_are_accepted(self) -> None:
        for stamp in (
            "2026-01-02T03:04:05Z",
            "2026-01-02T03:04:05.1Z",
            "2026-01-02T03:04:05.123456Z",
        ):
            with self.subTest(stamp=stamp):
                event = normalize_event(
                    {"type": "daily_digest", "title": "daily"}, received_at=stamp
                )
                self.assertEqual(event["received_at"], stamp)

    def test_garbage_received_at_is_rejected_on_write(self) -> None:
        for stamp in (
            "2026-01-02",
            "not-a-date",
            "2026-13-40T00:00:00Z",
            "2026-01-02T03:04:05+00:00",
            "2026-01-02T03:04:05",
            "",
            " ",
        ):
            with self.subTest(stamp=stamp), self.assertRaises(EventValidationError):
                normalize_event(
                    {"type": "daily_digest", "title": "daily"}, received_at=stamp
                )

    def test_garbage_received_at_is_rejected_on_read_and_missing_is_legacy(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "events.jsonl"
            bad = {"type": "daily_digest", "title": "bad", "received_at": "yesterday"}
            path.write_text(json.dumps(bad) + "\n", encoding="utf-8")
            with self.assertRaises(EventStoreError):
                EventStore(path).read_events()
            legacy = {"type": "daily_digest", "title": "legacy"}
            path.write_text(json.dumps(legacy) + "\n", encoding="utf-8")
            self.assertEqual(EventStore(path).read_events(), [legacy])


REAL_PAYLOADS = (
    {
        "schema": "fah-event/v1",
        "type": "daily_digest",
        "title": "FAH daily",
        "detail": "3 issues",
        "url": "https://github.com/free-autonomy-harness/fah-core/actions/runs/1",
        "run_id": 48963025855,
        "source": "daily",
    },
    {
        "type": "publish_dispatched",
        "title": "[fain] #43",
        "detail": "success via minimax",
        "url": "https://example.com/run/43",
        "id": "publish-43",
        "run_id": "43",
        "source": "publish",
    },
    {
        "type": "agent_failed",
        "title": "agent failed",
        "detail": "timeout",
        "source": "work",
    },
    {
        "type": "export_completed",
        "title": "hello export",
        "detail": "rows=2",
        "source": "hello-export",
    },
)


class BehavioralParityTest(unittest.TestCase):
    """Producer↔consumer: реальные payload'ы проходят схему, нормализацию и round-trip."""

    def setUp(self) -> None:
        self.schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "events.jsonl"

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_real_payloads_round_trip_through_schema_and_store(self) -> None:
        store = EventStore(self.path)
        stamp = "2026-01-02T03:04:05.000Z"
        for payload in REAL_PAYLOADS:
            with self.subTest(event_type=payload["type"]):
                dispatch = {"event_type": "harness-event", "client_payload": payload}
                self.assertEqual(
                    _schema_errors(
                        dispatch,
                        self.schema["definitions"]["harnessEventDispatch"],
                        self.schema,
                    ),
                    [],
                )
                event = normalize_event(payload, received_at=stamp)
                self.assertEqual(
                    _schema_errors(
                        event, self.schema["definitions"]["eventRecord"], self.schema
                    ),
                    [],
                )
                self.assertTrue(store.append(payload, received_at=stamp).appended)
                stored = store.read_events()[-1]
                self.assertEqual(stored, event)
                # Повторная нормализация сохранённой записи стабильна (consumer→producer).
                self.assertEqual(
                    normalize_event(stored, received_at=stored["received_at"]), stored
                )


class LegacySchemaTest(unittest.TestCase):
    """Схема принимает исторические записи старого writer'а."""

    def setUp(self) -> None:
        self.schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))

    def assert_branch(self, record: object, name: str) -> None:
        matches = [
            branch
            for branch in ("harnessEventDispatch", "eventRecord", "legacyEventRecord")
            if not _schema_errors(record, self.schema["definitions"][branch], self.schema)
        ]
        self.assertEqual(matches, [name], record)

    def test_old_writer_record_without_schema_is_legacy(self) -> None:
        self.assert_branch(
            {
                "type": "daily_digest",
                "title": "daily",
                "detail": "",
                "url": "",
                "received_at": "2026-01-02T03:04:05.000Z",
                "source": "daily",
                "id": "run:1001:daily_digest",
                "run_id": "1001",
            },
            "legacyEventRecord",
        )

    def test_legacy_without_id_and_received_at_is_readable(self) -> None:
        self.assert_branch({"type": "daily_digest", "title": "daily"}, "legacyEventRecord")

    def test_legacy_with_id_but_missing_received_at(self) -> None:
        self.assert_branch(
            {"type": "daily_digest", "title": "daily", "id": "e-1"},
            "legacyEventRecord",
        )

    def test_normalized_record_is_event_record_not_legacy(self) -> None:
        event = normalize_event(
            {"type": "daily_digest", "title": "daily", "run_id": 1},
            received_at="2026-01-02T03:04:05.000Z",
        )
        self.assert_branch(event, "eventRecord")

    def test_legacy_with_garbage_received_at_is_invalid(self) -> None:
        record = {"type": "daily_digest", "title": "daily", "received_at": "yesterday"}
        self.assertNotEqual(_schema_errors(record, self.schema, self.schema), [])


class LegacyIdentityTest(unittest.TestCase):
    """Legacy-записи без id дедупятся по стабильному ключу, а не схлопываются."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "events.jsonl"
        self.store = EventStore(self.path)

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_two_different_legacy_events_are_not_duplicates(self) -> None:
        first = {"type": "daily_digest", "title": "one", "received_at": "2026-01-02T03:04:05.000Z"}
        second = {"type": "daily_digest", "title": "two", "received_at": "2026-01-02T03:04:05.000Z"}
        self.assertNotEqual(event_identity(first), event_identity(second))
        # Тот же контент, другой ts — тоже другое событие (ts входит в ключ).
        later = dict(first, received_at="2026-01-03T00:00:00.000Z")
        self.assertNotEqual(event_identity(first), event_identity(later))
        # Порядок полей и повтор того же события ключ не меняют.
        reordered = {key: first[key] for key in reversed(list(first))}
        self.assertEqual(event_identity(first), event_identity(reordered))

    def test_legacy_run_event_is_deduped_on_append(self) -> None:
        legacy = {
            "type": "daily_digest",
            "title": "daily",
            "run_id": "1001",
            "received_at": "2026-01-02T03:04:05.000Z",
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(legacy) + "\n", encoding="utf-8")
        result = self.store.append({"type": "daily_digest", "title": "other", "run_id": 1001})
        self.assertFalse(result.appended)
        self.assertEqual(result.event, legacy)
        self.assertEqual(self.store.read_events(), [legacy])
        # Другой тип при том же run_id — другое событие.
        self.assertTrue(
            self.store.append({"type": "publish_dispatched", "title": "x", "run_id": 1001}).appended
        )


class SecretRedactionScopeTest(unittest.TestCase):
    """conn-audit4 P1: редактируется только свободный текст, не служебные поля."""

    def test_received_at_is_never_redacted_by_secret_value(self) -> None:
        # TELEGRAM_CHAT_ID=42 больше не попадает в secret_values, но даже явное
        # значение секрета "42" не должно ломать ISO-метку received_at.
        event = normalize_event(
            {"type": "daily_digest", "title": "42 events", "detail": "id=42"},
            received_at="2026-12-28T06:42:00Z",
            secret_values=["42"],
        )
        self.assertEqual(event["received_at"], "2026-12-28T06:42:00Z")
        self.assertEqual(event["title"], "*** events")
        self.assertEqual(event["detail"], "id=***")

    def test_service_fields_survive_secret_redaction(self) -> None:
        event = normalize_event(
            {
                "type": "publish_dispatched",
                "title": "owner/repo publish",
                "detail": "https://github.com/owner/repo/issues/1",
                "run_id": "42",
                "id": "42",
            },
            received_at="2026-06-42T00:00:00Z".replace("42", "01"),
            secret_values=["owner/repo", "42"],
        )
        self.assertEqual(event["received_at"], "2026-06-01T00:00:00Z")
        self.assertEqual(event["run_id"], "42")
        self.assertEqual(event["title"], "*** publish")
        self.assertEqual(event["id"], "***")

    def test_surrogate_text_is_rejected_cleanly(self) -> None:
        for payload in (
            {"type": "daily_digest", "title": "\ud800"},
            {"type": "daily_digest", "title": "ok", "detail": "x\udfff"},
            {"type": "daily_digest", "title": "ok", "id": "\ud800"},
            {"type": "daily_digest", "title": "ok", "url": "https://e/\ud800"},
        ):
            with self.subTest(payload=payload), self.assertRaises(EventValidationError) as caught:
                normalize_event(payload)
            self.assertNotIsInstance(caught.exception, UnicodeEncodeError)

    def test_surrogate_payload_does_not_create_store(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "events.jsonl"
            store = EventStore(path)
            with self.assertRaises(EventValidationError):
                store.append({"type": "daily_digest", "title": "\ud800"})
            self.assertFalse(path.exists())

    def test_surrogate_identity_is_rejected_cleanly(self) -> None:
        with self.assertRaises(EventValidationError) as caught:
            event_identity({"type": "daily_digest", "title": "\ud800"})
        self.assertNotIsInstance(caught.exception, UnicodeEncodeError)

    def test_surrogate_in_legacy_store_line_is_event_store_error(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "events.jsonl"
            path.write_text('{"type": "daily_digest", "title": "\\ud800"}\n', encoding="utf-8")
            with self.assertRaises(EventStoreError):
                EventStore(path).read_events()


class StoreDecodeAndSymlinkTest(unittest.TestCase):
    """conn-audit4 P3: huge-int JSON, surrogate-строка и symlink store."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_huge_integer_json_line_is_event_store_error(self) -> None:
        path = self.base / "events.jsonl"
        path.write_text(
            '{"type": "daily_digest", "title": "daily", "run_id": ' + "9" * 5000 + "}\n",
            encoding="utf-8",
        )
        with self.assertRaises(EventStoreError) as caught:
            EventStore(path).read_events()
        self.assertNotIsInstance(caught.exception, ValueError)

    def test_deeply_nested_json_line_is_event_store_error(self) -> None:
        path = self.base / "events.jsonl"
        path.write_text('{"a":' * 60000 + "1" + "}" * 60000 + "\n", encoding="utf-8")
        with self.assertRaises(EventStoreError):
            EventStore(path).read_events()

    def test_symlink_store_read_is_rejected_and_target_untouched(self) -> None:
        target = self.base / "target.txt"
        target.write_text("do-not-touch\n", encoding="utf-8")
        link = self.base / "events.jsonl"
        link.symlink_to(target)
        with self.assertRaises(EventStoreError):
            EventStore(link).read_events()
        self.assertEqual(target.read_text(encoding="utf-8"), "do-not-touch\n")

    def test_symlink_store_append_is_rejected_and_target_untouched(self) -> None:
        target = self.base / "target.txt"
        target.write_text("do-not-touch\n", encoding="utf-8")
        link = self.base / "events.jsonl"
        link.symlink_to(target)
        with self.assertRaises(EventStoreError):
            EventStore(link).append({"type": "daily_digest", "title": "daily"})
        self.assertEqual(target.read_text(encoding="utf-8"), "do-not-touch\n")

    def test_dangling_symlink_store_is_rejected(self) -> None:
        target = self.base / "missing.txt"
        link = self.base / "events.jsonl"
        link.symlink_to(target)
        with self.assertRaises(EventStoreError):
            EventStore(link).read_events()
        with self.assertRaises(EventStoreError):
            EventStore(link).append({"type": "daily_digest", "title": "daily"})
        self.assertFalse(target.exists())


class BoundedStoreReadTest(unittest.TestCase):
    """Store JSONL: чтение ограничено MAX_STORE_BYTES (fail-closed, O_NOFOLLOW)."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.path = self.base / "events.jsonl"

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_oversized_store_read_is_event_store_error(self) -> None:
        from fah_connection.event_store import MAX_STORE_BYTES

        self.path.write_bytes(
            b'{"type": "daily_digest", "title": "t"}\n'
            + b"x" * (MAX_STORE_BYTES)
        )
        with self.assertRaises(EventStoreError) as caught:
            EventStore(self.path).read_events()
        self.assertIn("larger than", str(caught.exception))

    def test_oversized_store_append_fails_closed_without_modifying(self) -> None:
        from fah_connection.event_store import MAX_STORE_BYTES

        with self.path.open("wb") as handle:
            handle.write(b'{"type": "daily_digest", "title": "t"}\n')
            handle.truncate(MAX_STORE_BYTES + 1)
        before = self.path.stat().st_size
        with self.assertRaises(EventStoreError) as caught:
            EventStore(self.path).append({"type": "daily_digest", "title": "new"})
        self.assertIn("larger than", str(caught.exception))
        self.assertEqual(self.path.stat().st_size, before)

    def test_store_at_exact_limit_parses_identically_one_over_fails(self) -> None:
        from fah_connection.event_store import MAX_STORE_BYTES

        base = b'{"type": "daily_digest", "title": "'
        suffix = b'"}\n'
        title_len = MAX_STORE_BYTES - len(base) - len(suffix)
        raw = base + b"a" * title_len + suffix
        self.assertEqual(len(raw), MAX_STORE_BYTES)
        self.path.write_bytes(raw)
        events = EventStore(self.path).read_events()
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["type"], "daily_digest")
        self.assertEqual(events[0]["title"], "a" * title_len)
        self.path.write_bytes(raw + b"\n")
        with self.assertRaises(EventStoreError) as caught:
            EventStore(self.path).read_events()
        self.assertIn("larger than", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
