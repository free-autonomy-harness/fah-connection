"""Bus-контракт T120: явный ack-журнал, CLI --event, таймаут с kill."""
from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import threading
import tracemalloc
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from fah_connection import bus as bus_module
from fah_connection import executor
from fah_connection.bus import EventBus
from fah_connection.event_store import EventStore

from support import RECORD_SCRIPT, ROOT, registry_entry, write_module, write_registry

EVENT = {
    "type": "daily_digest",
    "title": "FAH daily",
    "detail": "complete",
    "source": "daily",
}

# Пишет свой pid и «висит»: после таймаута шина обязана убить процесс.
PID_SLEEP_SCRIPT = """\
import os
import sys
import time

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
with open("pid.txt", "w", encoding="utf-8") as handle:
    handle.write(str(os.getpid()))
time.sleep(10)
"""


class ContractTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.store = EventStore(self.base / "events.jsonl")
        self.ack_log = self.base / "acks.jsonl"

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def module(self, name: str = "probe", **kwargs: object) -> Path:
        kwargs.setdefault("subscribe", ("daily_digest",))
        return write_module(
            self.base, name, kwargs.pop("script", RECORD_SCRIPT), **kwargs
        )

    def registry(self, *entries: dict[str, object]) -> Path:
        return write_registry(self.base, list(entries))

    def bus(self, registry_path: Path, **kwargs: object) -> EventBus:
        kwargs.setdefault("ack_log_path", self.ack_log)
        return EventBus(self.store, registry_path=registry_path, **kwargs)

    def ack_records(self, path: Path | None = None) -> list[dict]:
        target = path or self.ack_log
        if not target.exists():
            return []
        return [
            json.loads(line)
            for line in target.read_text(encoding="utf-8").splitlines()
        ]

    def run_main(self, argv: list[str], env: dict[str, str] | None = None):
        stdout = io.StringIO()
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, env or {}, clear=False), \
             redirect_stdout(stdout), redirect_stderr(stderr):
            code = bus_module.main(argv)
        return code, stdout.getvalue(), stderr.getvalue()

    def write_event_file(self, name: str = "event.json") -> Path:
        path = self.base / name
        path.write_text(json.dumps(EVENT), encoding="utf-8")
        return path


class AckLogTest(ContractTestCase):
    def test_ack_log_records_attempts_and_skips_ledger_replays(self) -> None:
        self.module("flaky", script="""\
import json
import os
import sys

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
if not os.path.exists("failed-once.marker"):
    open("failed-once.marker", "w").close()
    raise SystemExit(1)
json.loads(sys.stdin.read())
""")
        self.module("steady")
        registry_path = self.registry(registry_entry("flaky"), registry_entry("steady"))

        first = self.bus(registry_path).publish(dict(EVENT, id="ack-1"))
        self.assertEqual(
            [(item.module, item.status) for item in first.modules],
            [("flaky", "error"), ("steady", "delivered")],
        )
        records = self.ack_records()
        self.assertEqual(
            [(item["module"], item["status"], item["ack"]) for item in records],
            [("flaky", "error", False), ("steady", "delivered", True)],
        )
        for record in records:
            self.assertEqual(record["identity"], ["id", "ack-1"])
            self.assertFalse(record["duplicate"])
            self.assertRegex(record["at"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")

        stderr = io.StringIO()
        with redirect_stderr(stderr):
            second = self.bus(registry_path).publish(dict(EVENT, id="ack-1"))
        self.assertEqual(
            [(item.module, item.status) for item in second.modules],
            [("flaky", "delivered"), ("steady", "delivered")],
        )
        # steady уже acknowledged в прошлый раз: журнал не дублирует его.
        records = self.ack_records()
        self.assertEqual(len(records), 3)
        self.assertEqual(
            (records[2]["module"], records[2]["status"], records[2]["ack"],
             records[2]["duplicate"]),
            ("flaky", "delivered", True, True),
        )
        self.assertEqual([item.module for item in second.acks], ["flaky"])

    def test_ack_log_path_defaults_next_to_store_and_env_override(self) -> None:
        bus = EventBus(self.store)
        self.assertEqual(bus.ack_log_path, Path(str(self.store.path) + ".acks.jsonl"))
        with mock.patch.dict(os.environ, {"FAH_ACK_LOG": str(self.base / "env.jsonl")}):
            self.assertEqual(
                EventBus(self.store).ack_log_path, self.base / "env.jsonl"
            )
        self.assertEqual(
            EventBus(self.store, ack_log_path=self.ack_log).ack_log_path, self.ack_log
        )

    def test_unwritable_ack_log_does_not_block_delivery(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            result = self.bus(registry_path, ack_log_path=self.base).publish(EVENT)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("probe", "delivered"),
        ])
        self.assertTrue((module_dir / "record.jsonl").exists())
        self.assertIn("ack log unavailable", stderr.getvalue())

    def test_timeout_is_acked_as_failure_and_kills_the_process(self) -> None:
        module_dir = self.module("slow", script=PID_SLEEP_SCRIPT)
        registry_path = self.registry(registry_entry("slow"))
        stderr = io.StringIO()
        with mock.patch.object(executor, "DISPATCH_TIMEOUT_SECONDS", 0.3), \
             redirect_stderr(stderr):
            result = self.bus(registry_path).publish(dict(EVENT, id="timeout-1"))
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("slow", "timeout"),
        ])
        pid = int((module_dir / "pid.txt").read_text(encoding="utf-8"))
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)
        records = self.ack_records()
        self.assertEqual(
            [(item["module"], item["status"], item["ack"]) for item in records],
            [("slow", "timeout", False)],
        )
        self.assertIn("process killed", stderr.getvalue())


class CliEventTest(ContractTestCase):
    def test_event_file_path_runs_the_bus(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        path = self.write_event_file()
        code, stdout, _ = self.run_main([
            "--event", str(path),
            "--store", str(self.store.path),
            "--registry", str(registry_path),
            "--ack-log", str(self.ack_log),
        ])
        self.assertEqual(code, 0)
        self.assertIn("event-store: appended", stdout)
        self.assertIn("probe: delivered", stdout)
        self.assertEqual(len(self.store.read_events()), 1)
        self.assertEqual(len((module_dir / "record.jsonl").read_text().splitlines()), 1)
        self.assertEqual(len(self.ack_records()), 1)

    def test_inline_json_and_stdin_sources(self) -> None:
        self.module()
        registry_path = self.registry(registry_entry("probe"))
        base_args = [
            "--store", str(self.store.path),
            "--registry", str(registry_path),
            "--ack-log", str(self.ack_log),
        ]
        code, stdout, _ = self.run_main(["--event", json.dumps(EVENT), *base_args])
        self.assertEqual(code, 0)
        self.assertIn("probe: delivered", stdout)

        stdin = io.StringIO(json.dumps(dict(EVENT, title="from stdin")))
        with mock.patch.object(sys, "stdin", stdin):
            code, stdout, _ = self.run_main(["--event", "-", *base_args])
        self.assertEqual(code, 0)
        self.assertEqual(len(self.store.read_events()), 2)

    def test_missing_event_file_is_a_clear_error(self) -> None:
        code, _, stderr = self.run_main(["--event", str(self.base / "absent.json")])
        self.assertEqual(code, 2)
        self.assertIn("event file not found", stderr)
        self.assertFalse(self.store.path.exists())

    def test_invalid_json_is_rejected_before_append(self) -> None:
        code, _, stderr = self.run_main([
            "--event", '{"type": ', "--store", str(self.store.path),
        ])
        self.assertEqual(code, 2)
        self.assertIn("event rejected", stderr)
        self.assertFalse(self.store.path.exists())

    def test_invalid_registry_is_reported_and_keeps_store_first(self) -> None:
        path = self.write_event_file()
        code, stdout, stderr = self.run_main([
            "--event", str(path),
            "--store", str(self.store.path),
            "--registry", str(self.base / "absent.json"),
            "--ack-log", str(self.ack_log),
        ])
        self.assertEqual(code, 1)
        self.assertIn("registry: invalid", stdout)
        self.assertIn("registry invalid", stderr)
        self.assertIn("absent.json", stderr)
        # Store-first: событие не теряется из-за невалидного реестра.
        self.assertEqual(len(self.store.read_events()), 1)

    def test_module_failure_sets_exit_code_one(self) -> None:
        self.module("crash", script="""\
import sys

if "--healthcheck" in sys.argv[1:]:
    raise SystemExit(0)
raise SystemExit(1)
""")
        registry_path = self.registry(registry_entry("crash"))
        path = self.write_event_file()
        code, stdout, _ = self.run_main([
            "--event", str(path),
            "--store", str(self.store.path),
            "--registry", str(registry_path),
            "--ack-log", str(self.ack_log),
        ])
        self.assertEqual(code, 1)
        self.assertIn("crash: error", stdout)

    def test_dry_run_prints_normalized_event_without_side_effects(self) -> None:
        path = self.write_event_file()
        code, stdout, _ = self.run_main([
            "--event", str(path),
            "--store", str(self.store.path),
            "--ack-log", str(self.ack_log),
        ] + ["--dry-run"])
        self.assertEqual(code, 0)
        event = json.loads(stdout)
        self.assertEqual(event["type"], "daily_digest")
        self.assertEqual(event["schema"], "fah-event/v1")
        self.assertIn("received_at", event)
        self.assertFalse(self.store.path.exists())
        self.assertFalse(self.ack_log.exists())

    def test_empty_event_json_keeps_legacy_noop(self) -> None:
        code, _, stderr = self.run_main([], env={"EVENT_JSON": ""})
        self.assertEqual(code, 0)
        self.assertIn("nothing to do", stderr)

    def test_example_event_runs_through_two_real_modules(self) -> None:
        export_path = self.base / "export" / "hello.jsonl"
        code, stdout, _ = self.run_main(
            [
                "--event", str(ROOT / "examples" / "daily_digest.json"),
                "--store", str(self.store.path),
                "--registry", str(ROOT / "modules.json"),
                "--ack-log", str(self.ack_log),
            ],
            env={
                "FAH_HELLO_EXPORT_OUT": str(export_path),
                # Не дать реальному telegram-коннектору уйти в сеть.
                "TELEGRAM_BOT_TOKEN": "",
                "TELEGRAM_CHAT_ID": "",
            },
        )
        self.assertEqual(code, 0)
        self.assertIn("console: delivered", stdout)
        self.assertIn("hello-export: delivered", stdout)
        self.assertIn("telegram: missing-secrets", stdout)
        self.assertEqual(len(export_path.read_text(encoding="utf-8").splitlines()), 1)
        acked = {item["module"]: item["ack"] for item in self.ack_records()}
        # modules.json расширяется независимыми PR (#13/#14/#15): сверяем только
        # ожидаемые имена, иначе любой новый модуль (даже disabled) ломает тест.
        self.assertEqual(
            {name: acked.get(name) for name in ("console", "hello-export", "telegram")},
            {
                "console": True,
                "hello-export": True,
                "telegram": False,
            },
        )

    def test_huge_event_file_is_rejected_without_buffering_it(self) -> None:
        # Лимит MAX_EVENT_FILE_BYTES должен действовать ДО чтения: 32 МБ
        # sparse-файл не должен оказаться в памяти целиком.
        path = self.base / "huge-event.json"
        with path.open("wb") as handle:
            handle.truncate(32 * 1024 * 1024)
        tracemalloc.start()
        try:
            code, _, stderr = self.run_main(["--event", str(path)])
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(code, 2)
        self.assertIn("larger than", stderr)
        self.assertLess(peak, 8 * 1024 * 1024)
        self.assertFalse(self.store.path.exists())

    @unittest.skipUnless(hasattr(os, "mkfifo"), "mkfifo is POSIX-only")
    def test_fifo_event_file_is_rejected_without_blocking(self) -> None:
        # read() на FIFO висит навсегда: чтение обязано отказать, а не встать.
        fifo = self.base / "event.fifo"
        os.mkfifo(fifo)
        outcome: list[BaseException] = []

        def read() -> None:
            try:
                bus_module._read_event_file(fifo)
            except BaseException as exc:  # noqa: BLE001 - фиксируем любой исход
                outcome.append(exc)

        thread = threading.Thread(target=read, daemon=True)
        thread.start()
        thread.join(5)
        self.assertFalse(thread.is_alive(), "_read_event_file blocked on a FIFO")
        self.assertEqual(len(outcome), 1)
        self.assertIsInstance(outcome[0], bus_module.EventValidationError)


if __name__ == "__main__":
    unittest.main()
