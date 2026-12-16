"""Проверки JSONL event-store и канонического id события."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from fah_connection.event_store import (
    EventStore,
    EventStoreError,
    EventValidationError,
    normalize_event,
)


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


if __name__ == "__main__":
    unittest.main()
