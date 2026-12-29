"""conn audit7: JSON parse-ошибки (huge int / глубокая вложенность) в modules/ledger.

json.loads кидает ValueError на int > 4300 цифр и RecursionError на глубокой
вложенности; оба обязаны превращаться в контрактную ошибку (RegistryValidationError
/ DurableStoreError), а не в сырой traceback.
"""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from fah_connection.durable_store import DurableStoreError, merge_ledger
from fah_connection.errors import RegistryValidationError
from fah_connection.modules import ModuleRegistry

NAME = "a" * 64 + ".json"
DEEP = b"[" * 100_000 + b"]" * 100_000


class RegistryJsonBoundsTest(unittest.TestCase):
    def _load(self, raw: bytes) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "modules.json"
            path.write_bytes(raw)
            ModuleRegistry.load(path)

    def test_huge_int_is_registry_validation_error(self) -> None:
        raw = b'{"version": 1, "modules": [], "junk": ' + b"9" * 5000 + b"}"
        with self.assertRaises(RegistryValidationError):
            self._load(raw)

    def test_deep_nesting_is_registry_validation_error(self) -> None:
        raw = b'{"version": 1, "modules": ' + DEEP + b"}"
        with self.assertRaises(RegistryValidationError):
            self._load(raw)

    def test_duplicate_key_keeps_diagnostic_message(self) -> None:
        raw = b'{"version": 1, "modules": {}, "modules": {}}'
        with self.assertRaises(RegistryValidationError) as ctx:
            self._load(raw)
        self.assertIn("дубликат JSON-ключа", str(ctx.exception))


class LedgerJsonBoundsTest(unittest.TestCase):
    def test_incoming_huge_int_is_durable_store_error(self) -> None:
        incoming = b'{"identity": [1, ' + b"9" * 5000 + b'], "received_by": {}}'
        with self.assertRaises(DurableStoreError):
            merge_ledger(None, incoming, NAME)

    def test_stored_huge_int_is_durable_store_error(self) -> None:
        current = b'{"identity": ["a", "b"], "received_by": {"m": ' + b"9" * 5000 + b"}}"
        incoming = b'{"identity": ["a", "b"], "received_by": {}}'
        with self.assertRaises(DurableStoreError):
            merge_ledger(current, incoming, NAME)

    def test_deep_nesting_is_durable_store_error(self) -> None:
        incoming = b'{"identity": ' + DEEP + b', "received_by": {}}'
        with self.assertRaises(DurableStoreError):
            merge_ledger(None, incoming, NAME)

    def test_stored_deep_nesting_is_durable_store_error(self) -> None:
        current = b'{"identity": ["a", "b"], "received_by": ' + DEEP + b"}"
        incoming = b'{"identity": ["a", "b"], "received_by": {"m": "delivered"}}'
        with self.assertRaises(DurableStoreError):
            merge_ledger(current, incoming, NAME)

    def test_valid_ledger_still_merges(self) -> None:
        incoming = b'{"identity": ["a", "b"], "received_by": {"m": "delivered"}}'
        merged = json.loads(merge_ledger(None, incoming, NAME))
        self.assertEqual(merged["identity"], ["a", "b"])
        self.assertEqual(merged["received_by"], {"m": "delivered"})


if __name__ == "__main__":
    unittest.main()
