"""conn audit11: OverflowError в timeout_seconds и query-redaction api-key/access-token.

manifest._timeout_field: YAML int-гигант (10**400) давал сырой OverflowError
мимо ManifestError; шина/реестр/healthcheck падали traceback вместо
fail-closed отказа. event_store.redact_text не маскировал ``api-key=`` /
``apikey=`` / ``access-token=`` (только ``api_key``/``api-key``-? проверка
не покрывала дефис/без-разделитель/дефис токена): секрет утекал в JSONL.
"""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from fah_connection.errors import ManifestError, RegistryValidationError
from fah_connection.event_store import normalize_event, redact_text
from fah_connection.manifest import parse_manifest
from fah_connection.modules import ModuleRegistry

HUGE = "1" + "0" * 400


class ManifestTimeoutOverflowTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tempdir.name)
        (self.root / "x.py").write_text("print('ok')\n", encoding="utf-8")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def _parse(self, healthcheck: str):
        text = (
            "name: test\nkind: connector\nentrypoint: x.py\nhealthcheck:\n"
            f"{healthcheck}"
        )
        return parse_manifest(text, module_dir=self.root)

    def test_huge_int_timeout_is_manifest_error_http(self) -> None:
        with self.assertRaises(ManifestError):
            self._parse(
                "  type: http\n  url: https://example.test\n"
                f"  timeout_seconds: {HUGE}\n"
            )

    def test_huge_int_timeout_is_manifest_error_tcp(self) -> None:
        with self.assertRaises(ManifestError):
            self._parse(
                "  type: tcp\n  host: example.test\n  port: 80\n"
                f"  timeout_seconds: {HUGE}\n"
            )

    def test_negative_huge_int_timeout_is_manifest_error(self) -> None:
        with self.assertRaises(ManifestError):
            self._parse(
                "  type: http\n  url: https://example.test\n"
                f"  timeout_seconds: -{HUGE}\n"
            )

    def test_registry_load_wraps_huge_timeout_into_validation_error(self) -> None:
        (self.root / "module.yml").write_text(
            "name: sample\nkind: connector\nentrypoint: x.py\nhealthcheck:\n"
            "  type: http\n  url: https://example.test\n"
            f"  timeout_seconds: {HUGE}\n",
            encoding="utf-8",
        )
        registry = self.root / "modules.json"
        registry.write_text(
            json.dumps(
                {
                    "version": 1,
                    "modules": [
                        {
                            "name": "sample",
                            "repo": "owner/repo",
                            "manifest": "module.yml",
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        with self.assertRaises(RegistryValidationError):
            ModuleRegistry.load(registry)

    def test_normal_and_non_finite_timeouts_unchanged(self) -> None:
        ok = self._parse(
            "  type: http\n  url: https://example.test\n  timeout_seconds: 2\n"
        )
        self.assertEqual(ok["healthcheck"]["timeout_seconds"], 2.0)
        for raw in (".nan", ".inf", "-.inf"):
            with self.subTest(raw=raw), self.assertRaises(ManifestError):
                self._parse(
                    "  type: http\n  url: https://example.test\n"
                    f"  timeout_seconds: {raw}\n"
                )


class QueryRedactionTest(unittest.TestCase):
    def test_api_key_and_access_token_query_forms_are_redacted(self) -> None:
        url = (
            "https://example.test/cb?api-key=SECRET1&apikey=SECRET2"
            "&access-token=SECRET3&api_key=SECRET4&x=1"
        )
        redacted = redact_text(url)
        for secret in ("SECRET1", "SECRET2", "SECRET3", "SECRET4"):
            self.assertNotIn(secret, redacted)
        self.assertEqual(
            redacted,
            "https://example.test/cb?api-key=***&apikey=***"
            "&access-token=***&api_key=***&x=1",
        )

    def test_normalize_event_redacts_api_key_in_url(self) -> None:
        event = normalize_event(
            {
                "type": "daily_digest",
                "title": "daily",
                "url": "https://example.test/cb?api-key=TOPSECRET&access-token=OTHER",
            },
            received_at="2026-01-02T03:04:05.000Z",
        )
        dumped = json.dumps(event)
        self.assertNotIn("TOPSECRET", dumped)
        self.assertNotIn("OTHER", dumped)
        self.assertEqual(
            event["url"],
            "https://example.test/cb?api-key=***&access-token=***",
        )

    def test_plain_query_and_token_forms_still_work(self) -> None:
        self.assertEqual(
            redact_text("https://example.test/cb?token=abc123&x=1"),
            "https://example.test/cb?token=***&x=1",
        )
        self.assertEqual(
            redact_text("Authorization: Bearer abcdefgh123"),
            "Authorization: Bearer ***",
        )


if __name__ == "__main__":
    unittest.main()
