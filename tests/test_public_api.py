"""Тесты публичного API fah_connection."""
from __future__ import annotations

import unittest

import fah_connection


class PublicApiTest(unittest.TestCase):
    def test_contract_exports_are_available(self) -> None:
        expected = {
            "AppendResult",
            "EventBus",
            "EventStore",
            "EventStoreError",
            "EventValidationError",
            "ModuleRegistry",
            "ModuleResult",
            "PublishResult",
            "RegistryValidationError",
        }
        self.assertEqual(set(fah_connection.__all__), expected)
        for name in expected:
            self.assertTrue(hasattr(fah_connection, name))


if __name__ == "__main__":
    unittest.main()
