"""Шина: store-first, изолированный subprocess-модуль, env, дедуп, redaction."""
from __future__ import annotations

import contextlib
import fcntl
import io
import json
import os
import shlex
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from fah_connection import bus as bus_module
from fah_connection import executor
from fah_connection.bus import EventBus
from fah_connection.event_store import EventStore, EventStoreError
from fah_connection.modules import ModuleRegistry

from support import (
    CRASH_SCRIPT,
    FLAKY_SCRIPT,
    LEAK_SCRIPT,
    RECORD_SCRIPT,
    ROOT,
    SLEEP_SCRIPT,
    UNHEALTHY_SCRIPT,
    registry_entry,
    write_module,
    write_registry,
)

EVENT = {
    "type": "daily_digest",
    "title": "FAH daily",
    "detail": "complete",
    "url": "https://example.com/run/1",
    "source": "daily",
}


class BusTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.base = Path(self.tempdir.name)
        self.store = EventStore(self.base / "events.jsonl")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def module(self, name: str = "probe", **kwargs: object) -> Path:
        kwargs.setdefault("subscribe", ("daily_digest",))
        return write_module(self.base, name, kwargs.pop("script", RECORD_SCRIPT), **kwargs)

    def registry(self, *entries: dict[str, object]) -> Path:
        return write_registry(self.base, list(entries))

    def publish(self, registry_path: Path, payload: dict[str, object] | None = None, env: dict | None = None):
        bus = EventBus(self.store, registry_path=registry_path)
        with mock.patch.dict(os.environ, env or {}, clear=False):
            return bus.publish(dict(payload or EVENT))

    @staticmethod
    def records(module_dir: Path) -> list[dict]:
        path = module_dir / "record.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


class StoreFirstTest(BusTestCase):
    def test_module_receives_the_stored_event_not_the_raw_payload(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        result = self.publish(
            registry_path,
            dict(EVENT, id="daily-1", extra="not-stored", TELEGRAM_BOT_TOKEN="leak"),
        )
        self.assertTrue(result.append.appended)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("probe", "delivered"),
        ])
        stored = self.store.read_events()
        self.assertEqual(len(stored), 1)
        received = self.records(module_dir)[0]["event"]
        self.assertEqual(received, stored[0])
        self.assertIn("received_at", received)
        self.assertNotIn("extra", received)
        self.assertNotIn("leak", json.dumps(received))

    def test_duplicate_event_without_id_is_deduped_by_canonical_id(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        payload = {"type": "daily_digest", "title": "one", "source": "daily"}
        first = self.publish(registry_path, payload)
        second = self.publish(registry_path, payload)
        self.assertTrue(first.append.appended)
        self.assertFalse(second.append.appended)
        # Результат первой доставки возвращается, но модуль не перезапускается.
        self.assertEqual(
            [(item.module, item.status) for item in second.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(len(self.records(module_dir)), 1)
        stored = self.store.read_events()
        self.assertEqual(len(stored), 1)
        self.assertTrue(stored[0]["id"].startswith("sha256:"))

    def test_read_back_error_after_append_still_dispatches(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        stderr = io.StringIO()
        with mock.patch.object(
            EventBus, "_stored_event", side_effect=EventStoreError("read boom")
        ), redirect_stderr(stderr):
            result = bus.publish(dict(EVENT, id="append-then-read-error"))
        self.assertTrue(result.append.appended)
        self.assertEqual(
            [(item.module, item.status) for item in result.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(self.records(module_dir)[0]["event"]["id"], "append-then-read-error")
        self.assertEqual(len(self.store.read_events()), 1)
        self.assertIn("read-back", stderr.getvalue())

    def test_duplicate_redelivers_only_modules_without_success(self) -> None:
        flaky_dir = self.module("flaky", script=FLAKY_SCRIPT)
        steady_dir = self.module("steady")
        registry_path = self.registry(registry_entry("flaky"), registry_entry("steady"))
        first = self.publish(registry_path, dict(EVENT, id="dup-1"))
        self.assertEqual(
            [(item.module, item.status) for item in first.modules],
            [("flaky", "error"), ("steady", "delivered")],
        )
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            second = self.publish(registry_path, dict(EVENT, id="dup-1"))
        self.assertFalse(second.append.appended)
        self.assertEqual(
            [(item.module, item.status) for item in second.modules],
            [("flaky", "delivered"), ("steady", "delivered")],
        )
        # steady уже получил success и не перезапускался; flaky до-доставлен.
        self.assertEqual(len(self.records(steady_dir)), 1)
        self.assertEqual(len(self.records(flaky_dir)), 1)
        self.assertIn("duplicate", stderr.getvalue())

    def test_duplicate_after_success_replays_without_running_modules(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        self.publish(registry_path, dict(EVENT, id="dup-2"))
        second = self.publish(registry_path, dict(EVENT, id="dup-2"))
        self.assertFalse(second.append.appended)
        self.assertEqual(
            [(item.module, item.status) for item in second.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(len(self.records(module_dir)), 1)

    def test_invalid_registry_does_not_rollback_append(self) -> None:
        result = self.publish(self.base / "absent.json")
        self.assertTrue(result.append.appended)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("registry", "invalid"),
        ])
        self.assertEqual(len(self.store.read_events()), 1)

    def test_corrupt_utf8_ledger_quarantined_and_does_not_abort_batch(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        ev1 = dict(EVENT, id="corrupt-ledger-1", title="first")
        ev2 = dict(EVENT, id="corrupt-ledger-2", title="second")
        ledger_path = bus._ledger_path(ev1)
        assert ledger_path is not None
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        corrupt_bytes = b"\xff\xfe\x00broken-utf8\n"
        ledger_path.write_bytes(corrupt_bytes)

        stderr = io.StringIO()
        with redirect_stderr(stderr):
            res1 = bus.publish(ev1)
            res2 = bus.publish(ev2)

        self.assertEqual([(m.module, m.status) for m in res1.modules], [("probe", "delivered")])
        self.assertEqual([(m.module, m.status) for m in res2.modules], [("probe", "delivered")])
        records = self.records(module_dir)
        self.assertEqual([r["event"]["id"] for r in records], ["corrupt-ledger-1", "corrupt-ledger-2"])
        quarantine_path = Path(f"{ledger_path}.corrupt")
        self.assertTrue(quarantine_path.exists())
        self.assertEqual(quarantine_path.read_bytes(), corrupt_bytes)
        err_text = stderr.getvalue()
        self.assertIn("corrupted", err_text)
        self.assertIn("UnicodeDecodeError", err_text)

        # Повторная публикация ev1 не должна дублировать доставку: ledger восстановлен.
        dup = bus.publish(ev1)
        self.assertFalse(dup.append.appended)
        self.assertEqual(len(self.records(module_dir)), 2)

    def test_read_back_transient_os_error_retries_with_backoff(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        real_read = self.store.read_events
        calls = 0

        def flaky_read() -> list[dict]:
            nonlocal calls
            calls += 1
            if calls < 3:
                raise OSError("temporary read error")
            return real_read()

        with mock.patch.object(self.store, "read_events", side_effect=flaky_read), \
             mock.patch.object(bus_module, "_sleep") as sleep_mock:
            result = bus.publish(dict(EVENT, id="read-back-retry-ok"))

        self.assertEqual(calls, 3)
        self.assertEqual(sleep_mock.call_count, 2)
        self.assertEqual([(m.module, m.status) for m in result.modules], [("probe", "delivered")])
        received = self.records(module_dir)[0]["event"]
        self.assertEqual(received["id"], "read-back-retry-ok")
        self.assertIn("received_at", received)

    def test_read_back_persistent_os_error_reports_and_still_dispatches(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        stderr = io.StringIO()
        with mock.patch.object(
            self.store, "read_events", side_effect=OSError("disk offline")
        ) as read_mock, \
             mock.patch.object(bus_module, "_sleep") as sleep_mock, \
             redirect_stderr(stderr):
            result = bus.publish(dict(EVENT, id="read-back-oserror"))

        self.assertEqual(read_mock.call_count, bus_module.READ_BACK_ATTEMPTS)
        self.assertEqual(sleep_mock.call_count, bus_module.READ_BACK_ATTEMPTS - 1)
        self.assertEqual([(m.module, m.status) for m in result.modules], [("probe", "delivered")])
        self.assertEqual(self.records(module_dir)[0]["event"]["id"], "read-back-oserror")
        err_text = stderr.getvalue()
        self.assertIn("read-back", err_text)
        self.assertIn("disk offline", err_text)

    def test_ledger_lock_timeout_reports_explicit_error_and_dispatches(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        ev = dict(EVENT, id="lock-timeout-1")
        ledger_path = bus._ledger_path(ev)
        assert ledger_path is not None
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        holder = ledger_path.open("a+b")
        try:
            fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            stderr = io.StringIO()
            with mock.patch.object(bus_module, "LEDGER_LOCK_TIMEOUT_SECONDS", 0.08), \
                 mock.patch.object(bus_module, "LEDGER_LOCK_BACKOFF_SECONDS", 0.01), \
                 redirect_stderr(stderr):
                result = bus.publish(ev)
        finally:
            fcntl.flock(holder.fileno(), fcntl.LOCK_UN)
            holder.close()

        self.assertEqual([(m.module, m.status) for m in result.modules], [("probe", "delivered")])
        self.assertEqual(len(self.records(module_dir)), 1)
        err_text = stderr.getvalue()
        self.assertIn("TimeoutError", err_text)
        self.assertIn("timed out waiting for delivery ledger lock", err_text)

    def test_concurrent_writers_do_not_lose_or_duplicate_deliveries(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))

        # 1. Гонка двух писателей за один и тот же event id: ровно 1 запись и 1 доставка.
        dup_barrier = threading.Barrier(2)
        dup_results: list = []
        dup_errors: list[BaseException] = []
        dup_lock = threading.Lock()

        def publish_dup() -> None:
            try:
                bus = EventBus(EventStore(self.store.path), registry_path=registry_path)
                dup_barrier.wait(timeout=5)
                res = bus.publish(dict(EVENT, id="race-dup-1"))
                with dup_lock:
                    dup_results.append(res)
            except BaseException as exc:  # noqa: BLE001
                with dup_lock:
                    dup_errors.append(exc)

        t1 = threading.Thread(target=publish_dup)
        t2 = threading.Thread(target=publish_dup)
        t1.start()
        t2.start()
        t1.join(timeout=10)
        t2.join(timeout=10)
        self.assertEqual(dup_errors, [])
        self.assertEqual(len(dup_results), 2)
        self.assertEqual(len(self.store.read_events()), 1)
        self.assertEqual(len(self.records(module_dir)), 1)

        # 2. Гонка двух писателей с разными событиями: ни одно не теряется и не дублируется.
        batch_barrier = threading.Barrier(2)
        batch_errors: list[BaseException] = []

        def publish_batch(prefix: str) -> None:
            try:
                bus = EventBus(EventStore(self.store.path), registry_path=registry_path)
                batch_barrier.wait(timeout=5)
                for idx in range(5):
                    bus.publish(dict(EVENT, id=f"race-{prefix}-{idx}"))
            except BaseException as exc:  # noqa: BLE001
                with dup_lock:
                    batch_errors.append(exc)

        b1 = threading.Thread(target=publish_batch, args=("a",))
        b2 = threading.Thread(target=publish_batch, args=("b",))
        b1.start()
        b2.start()
        b1.join(timeout=15)
        b2.join(timeout=15)
        self.assertEqual(batch_errors, [])

        stored_ids = [ev["id"] for ev in self.store.read_events()]
        delivered_ids = [rec["event"]["id"] for rec in self.records(module_dir)]
        expected_ids = {"race-dup-1"} | {
            f"race-{prefix}-{idx}" for prefix in ("a", "b") for idx in range(5)
        }
        self.assertEqual(len(stored_ids), len(expected_ids))
        self.assertEqual(set(stored_ids), expected_ids)
        self.assertEqual(len(delivered_ids), len(expected_ids))
        self.assertEqual(set(delivered_ids), expected_ids)


class HugeJsonTest(BusTestCase):
    """Adversarial JSON: слишком длинные int и глубокая вложенность — отказ, не краш."""

    def test_huge_integer_literal_rejected_as_invalid_json(self) -> None:
        bus = EventBus(EventStore(self.base / "unused.jsonl"))
        raw = '{"type": "daily_digest", "title": "daily", "run_id": ' + "9" * 5000 + "}"
        with self.assertRaises(bus_module.EventValidationError) as caught:
            bus.publish_json(raw)
        self.assertIn("valid JSON", str(caught.exception))

    def test_deeply_nested_json_rejected_as_invalid_json(self) -> None:
        bus = EventBus(EventStore(self.base / "unused.jsonl"))
        raw = '{"a":' * 60000 + "1" + "}" * 60000
        with self.assertRaises(bus_module.EventValidationError):
            bus.publish_json(raw)

    def test_cli_rejects_huge_integer_event_without_traceback(self) -> None:
        stdout = io.StringIO()
        stderr = io.StringIO()
        raw = '{"type": "daily_digest", "title": "daily", "run_id": ' + "9" * 5000 + "}"
        with redirect_stderr(stderr), redirect_stdout(stdout):
            code = bus_module.main(
                [
                    "--event",
                    raw,
                    "--store",
                    str(self.base / "events.jsonl"),
                    "--registry",
                    str(self.base / "modules.json"),
                ]
            )
        self.assertEqual(code, 2)
        self.assertIn("valid JSON", stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())


class EventSourceProbeTest(BusTestCase):
    """Probe exists()/is_file() не должен крашить CLI OSError'ом (py3.12)."""

    def test_probe_oserror_is_treated_as_not_a_file(self) -> None:
        # py3.12: pathlib глотает лишь часть errno; ENAMETOOLONG (значение
        # >255 байт) и ELOOP пробрасываются как OSError, а не возвращают False.
        # Любая OSError на probe обязана вести себя как «не файл»: inline JSON
        # проходит, не-JSON даёт «event file not found», без traceback.
        oser = OSError(36, "File name too long")
        inline = '{"type": "daily_digest", "title": "probe"}'
        with mock.patch.object(Path, "exists", side_effect=oser):
            self.assertEqual(bus_module._read_event_source(inline), inline)
        with mock.patch.object(Path, "exists", side_effect=oser):
            with self.assertRaises(bus_module.EventValidationError) as caught:
                bus_module._read_event_source("not-a-path-no-brace")
        self.assertIn("event file not found", str(caught.exception))

    def test_cli_huge_integer_event_survives_probe_oserror(self) -> None:
        # Симуляция py3.12 на значении >255 байт: Path.exists() кидает
        # OSError ENAMETOOLONG. Ожидаем тот же отказ exit 2 без traceback,
        # что и на py3.14, где exists() ошибку глотает.
        real_exists = Path.exists

        def py312_exists(path: Path) -> bool:
            if len(os.fsencode(str(path))) > 255:
                raise OSError(36, "File name too long")
            return real_exists(path)

        raw = '{"type": "daily_digest", "title": "daily", "run_id": ' + "9" * 5000 + "}"
        stdout = io.StringIO()
        stderr = io.StringIO()
        with mock.patch.object(Path, "exists", py312_exists), \
                redirect_stderr(stderr), redirect_stdout(stdout):
            code = bus_module.main(
                [
                    "--event",
                    raw,
                    "--store",
                    str(self.base / "events.jsonl"),
                    "--registry",
                    str(self.base / "modules.json"),
                ]
            )
        self.assertEqual(code, 2)
        self.assertIn("valid JSON", stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())


class StdinEventSourceTest(BusTestCase):
    """'--event -': чтение stdin ограничено, как у файла события.

    Безлимитный sys.stdin.read() позволял исчерпать память одним пайпом;
    теперь лимит MAX_EVENT_FILE_BYTES действует и на stdin: превышение —
    fail-closed отказ без эха содержимого, валидный ввод — байт-в-байт
    прежний.
    """

    def cli(self, event_argv: list[str]) -> tuple[int, str, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        with redirect_stderr(stderr), redirect_stdout(stdout):
            code = bus_module.main(
                [
                    "--event",
                    *event_argv,
                    "--store",
                    str(self.base / "events.jsonl"),
                    "--registry",
                    str(self.base / "modules.json"),
                ]
            )
        return code, stdout.getvalue(), stderr.getvalue()

    def with_stdin_bytes(self, data: bytes):
        stdin = io.TextIOWrapper(io.BytesIO(data), encoding="utf-8")
        exit_stack = contextlib.ExitStack()
        exit_stack.enter_context(mock.patch.object(sys, "stdin", stdin))
        return exit_stack

    def with_stdin_pipe(self, data: bytes):
        """sys.stdin над РЕАЛЬНЫМ os.pipe(): feeder пишет data и закрывает write-конец.

        В отличие от BytesIO, unbounded read() на живом пайпе материализует
        весь поток в памяти (~33 MB tracked при 32 MB входе), поэтому
        tracemalloc-оракул ловит мутант binary.read(MAX+1) -> binary.read().
        """
        read_fd, write_fd = os.pipe()
        stdin = io.TextIOWrapper(os.fdopen(read_fd, "rb"), encoding="utf-8")
        exit_stack = contextlib.ExitStack()
        exit_stack.enter_context(mock.patch.object(sys, "stdin", stdin))
        exit_stack.callback(stdin.close)

        def feed() -> None:
            try:
                os.write(write_fd, data)
            finally:
                os.close(write_fd)

        feeder = threading.Thread(target=feed)
        feeder.start()
        return exit_stack, feeder

    def test_valid_stdin_event_passes_verbatim(self) -> None:
        self.module("probe")
        registry_path = self.registry(registry_entry("probe"))
        raw = json.dumps(dict(EVENT, title="x" * 777, source="daily"))
        with self.with_stdin_bytes(raw.encode("utf-8")):
            stdout = io.StringIO()
            stderr = io.StringIO()
            with redirect_stderr(stderr), redirect_stdout(stdout):
                code = bus_module.main(
                    [
                        "--event",
                        "-",
                        "--store",
                        str(self.base / "events.jsonl"),
                        "--registry",
                        str(registry_path),
                    ]
                )
        out = stdout.getvalue()
        self.assertEqual(code, 0)
        self.assertIn("appended", out)
        self.assertIn("probe: delivered", out)
        stored = self.store.read_events()
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0]["title"], "x" * 777)

    def test_oversized_stdin_event_is_rejected_without_echo(self) -> None:
        secret = "SECRET-TOKEN-" + "y" * 40
        oversized = (
            '{"type": "daily_digest", "source": "daily", "title": "'
            + secret
            + '"}'
        )
        self.publish(self.registry(registry_entry("probe")))
        stdin = io.TextIOWrapper(
            io.BytesIO(
                oversized.encode("utf-8")
                * (bus_module.MAX_EVENT_FILE_BYTES // len(oversized) + 2)
            ),
            encoding="utf-8",
        )
        with mock.patch.object(sys, "stdin", stdin):
            code, stdout, stderr = self.cli(["-"])
        self.assertEqual(code, 2)
        self.assertIn("larger than", stderr)
        self.assertNotIn(secret, stderr)
        self.assertNotIn(secret, stdout)
        self.assertNotIn("Traceback", stderr)
        self.assertFalse(stdout)
        stored = self.store.read_events()
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0]["title"], "FAH daily")

    def test_oversized_stdin_rejection_does_not_buffer_whole_stream(self) -> None:
        # Память ограничена лимитом+1, а не размером пайпа: 32 МБ на входе
        # не должны оказаться в памяти целиком (как у файла события).
        # BytesIO-версия была vacuous: unbounded BytesIO.read() — zero-copy,
        # tracemalloc видел peak≈0 и мутант binary.read(MAX+1) -> binary.read()
        # переживал тест. Реальный os.pipe() материализует unbounded read()
        # (~33 MB tracked), поэтому оракул ловит мутанта.
        import tracemalloc

        blob = b'{"type": "daily_digest", "source": "daily", "pad": "' \
            + b"z" * (32 * 1024 * 1024) + b'"}'
        self.publish(self.registry(registry_entry("probe")))
        tracemalloc.start()
        try:
            exit_stack, feeder = self.with_stdin_pipe(blob)
            try:
                with exit_stack:
                    code, _, stderr = self.cli(["-"])
            finally:
                feeder.join(timeout=10)
                self.assertFalse(feeder.is_alive())
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(code, 2)
        self.assertIn("larger than", stderr)
        # Bounded-код останавливается на MAX+1 байте (~1 MB tracked).
        # На живом пайпе unbounded read() мутанта материализовал бы весь
        # 33 MB поток и упал бы в этот ассерт (BytesIO такой мутант
        # переживала: zero-copy read() не трекался tracemalloc'ом).
        self.assertLess(peak, 8 * 1024 * 1024)

    def test_stdin_event_at_exact_limit_passes_and_one_over_fails(self) -> None:
        # Граница: ровно 1 MiB валидных байтов проходит, 1 MiB + 1 — отказ.
        raw = '{"type": "daily_digest", "source": "daily", "title": "'
        padding = (
            bus_module.MAX_EVENT_FILE_BYTES
            - len(raw.encode("utf-8"))
            - len('"}')
        )
        exact = raw + "a" * padding + '"}'
        self.assertEqual(len(exact.encode("utf-8")), bus_module.MAX_EVENT_FILE_BYTES)
        self.module("probe")
        with self.with_stdin_bytes(exact.encode("utf-8")):
            stdout = io.StringIO()
            stderr = io.StringIO()
            with redirect_stderr(stderr), redirect_stdout(stdout):
                code = bus_module.main(
                    [
                        "--event",
                        "-",
                        "--store",
                        str(self.base / "events.jsonl"),
                        "--registry",
                        str(self.registry(registry_entry("probe"))),
                    ]
                )
        self.assertEqual(code, 0)
        self.assertIn("appended", stdout.getvalue())

        one_over = exact + "b"
        stdin = io.TextIOWrapper(
            io.BytesIO(one_over.encode("utf-8")), encoding="utf-8"
        )
        with mock.patch.object(sys, "stdin", stdin):
            code, _, stderr = self.cli(["-"])
        self.assertEqual(code, 2)
        self.assertIn("larger than", stderr)

    def test_non_utf8_stdin_is_rejected_without_echo(self) -> None:
        stdin = io.TextIOWrapper(io.BytesIO(b'{"a": "\xff\xfe"}'), encoding="utf-8")
        with mock.patch.object(sys, "stdin", stdin):
            code, _, stderr = self.cli(["-"])
        self.assertEqual(code, 2)
        self.assertIn("not UTF-8", stderr)
        self.assertNotIn("Traceback", stderr)

    def test_text_only_stdin_stream_still_bounded(self) -> None:
        # Подмена sys.stdin текстовым стримом без .buffer (как в
        # contract-тесте с io.StringIO) обязана работать и быть ограничена.
        oversized = "z" * (bus_module.MAX_EVENT_FILE_BYTES + 5)
        stdin = io.StringIO(oversized)
        with mock.patch.object(sys, "stdin", stdin):
            code, _, stderr = self.cli(["-"])
        self.assertEqual(code, 2)
        self.assertIn("larger than", stderr)

        raw = json.dumps(dict(EVENT, title="textio", source="daily"))
        self.module("probe")
        stdin = io.StringIO(raw)
        with mock.patch.object(sys, "stdin", stdin):
            stdout = io.StringIO()
            stderr = io.StringIO()
            with redirect_stderr(stderr), redirect_stdout(stdout):
                code = bus_module.main(
                    [
                        "--event",
                        "-",
                        "--store",
                        str(self.base / "events.jsonl"),
                        "--registry",
                        str(self.registry(registry_entry("probe"))),
                    ]
                )
        self.assertEqual(code, 0)
        self.assertIn("appended", stdout.getvalue())


class BoundedLedgerTest(BusTestCase):
    """Delivery-ledger: bounded read + no-follow/regular + clean error path."""

    def test_oversized_ledger_is_ignored_with_warning_and_delivery_continues(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        event = dict(EVENT, id="ledger-oversize")
        path = bus._ledger_path(event)
        assert path is not None
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"{" + b" " * (bus_module.MAX_LEDGER_BYTES + 1) + b"}")
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            result = bus.publish(event)
        self.assertEqual(
            [(item.module, item.status) for item in result.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(len(self.records(module_dir)), 1)
        err = stderr.getvalue()
        self.assertIn("delivery ledger unavailable", err)
        self.assertIn("larger than", err)
        self.assertNotIn("Traceback", err)

    def test_symlink_ledger_is_not_followed_and_delivery_continues(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        event = dict(EVENT, id="ledger-symlink")
        path = bus._ledger_path(event)
        assert path is not None
        path.parent.mkdir(parents=True, exist_ok=True)
        victim = self.base / "victim.txt"
        victim.write_text("untouched\n", encoding="utf-8")
        os.symlink(victim, path)
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            result = bus.publish(event)
        self.assertEqual(
            [(item.module, item.status) for item in result.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(len(self.records(module_dir)), 1)
        self.assertEqual(victim.read_text(encoding="utf-8"), "untouched\n")
        self.assertIn("delivery ledger unavailable", stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())

    def test_deep_json_ledger_is_quarantined_not_crash(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        event = dict(EVENT, id="ledger-deep-json")
        path = bus._ledger_path(event)
        assert path is not None
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"[" * 60000 + b"]" * 60000)
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            result = bus.publish(event)
        self.assertEqual(
            [(item.module, item.status) for item in result.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(len(self.records(module_dir)), 1)
        self.assertIn("corrupted", stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())

    def test_ledger_at_exact_limit_is_honored(self) -> None:
        module_dir = self.module()
        registry_path = self.registry(registry_entry("probe"))
        bus = EventBus(self.store, registry_path=registry_path)
        event = dict(EVENT, id="ledger-limit")
        path = bus._ledger_path(event)
        assert path is not None
        path.parent.mkdir(parents=True, exist_ok=True)
        prefix = '{"identity": ["id", "ledger-limit"], "received_by": {"probe": "delivered", "pad": "'
        suffix = '"}}'
        pad = bus_module.MAX_LEDGER_BYTES - len(prefix) - len(suffix)
        raw = (prefix + "p" * pad + suffix).encode("utf-8")
        self.assertEqual(len(raw), bus_module.MAX_LEDGER_BYTES)
        json.loads(raw)
        path.write_bytes(raw)
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            result = bus.publish(event)
        # Ledger с exact-limit размером прочитан и учтён: модуль не перезапущен.
        self.assertEqual(
            [(item.module, item.status) for item in result.modules],
            [("probe", "delivered")],
        )
        self.assertEqual(self.records(module_dir), [])
        self.assertNotIn("unavailable", stderr.getvalue())


class IsolationTest(BusTestCase):
    def test_disabled_module_is_not_run_and_does_not_block_others(self) -> None:
        disabled_dir = self.module("disabled")
        working_dir = self.module("working")
        registry_path = self.registry(
            registry_entry("disabled", enabled=False),
            registry_entry("working"),
        )
        result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("disabled", "disabled"),
            ("working", "delivered"),
        ])
        self.assertEqual(self.records(disabled_dir), [])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_crashing_module_is_isolated(self) -> None:
        self.module("crash", script=CRASH_SCRIPT)
        working_dir = self.module("working")
        registry_path = self.registry(registry_entry("crash"), registry_entry("working"))
        result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("crash", "error"),
            ("working", "delivered"),
        ])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_unhealthy_module_is_isolated(self) -> None:
        self.module("sick", script=UNHEALTHY_SCRIPT)
        working_dir = self.module("working")
        registry_path = self.registry(registry_entry("sick"), registry_entry("working"))
        result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("sick", "unhealthy"),
            ("working", "delivered"),
        ])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_timeout_is_isolated(self) -> None:
        self.module("slow", script=SLEEP_SCRIPT)
        working_dir = self.module("working")
        registry_path = self.registry(registry_entry("slow"), registry_entry("working"))
        with mock.patch.object(executor, "DISPATCH_TIMEOUT_SECONDS", 0.3):
            result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("slow", "timeout"),
            ("working", "delivered"),
        ])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_missing_secret_skips_only_that_module(self) -> None:
        secret_dir = self.module("secret", required_secrets=["FAH_TEST_MISSING_SECRET"])
        working_dir = self.module("working")
        registry_path = self.registry(registry_entry("secret"), registry_entry("working"))
        with mock.patch.dict(os.environ, {"FAH_TEST_MISSING_SECRET": ""}, clear=False):
            result = self.publish(registry_path)
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("secret", "missing-secrets"),
            ("working", "delivered"),
        ])
        self.assertEqual(self.records(secret_dir), [])
        self.assertEqual(len(self.records(working_dir)), 1)

    def test_non_subscribed_module_is_skipped(self) -> None:
        self.module("other", subscribe=("publish_dispatched",))
        registry_path = self.registry(registry_entry("other"))
        result = self.publish(registry_path)
        self.assertEqual(result.modules, ())

    def test_trailing_wildcard_subscription_matches(self) -> None:
        module_dir = self.module("wild", subscribe=("daily.*",))
        registry_path = self.registry(registry_entry("wild"))
        result = self.publish(registry_path, {"type": "daily.digest", "title": "x"})
        self.assertEqual([(item.module, item.status) for item in result.modules], [
            ("wild", "delivered"),
        ])
        self.assertEqual(len(self.records(module_dir)), 1)


class EnvironmentTest(BusTestCase):
    def test_subprocess_gets_only_base_env_and_required_secrets(self) -> None:
        module_dir = self.module("env", required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("env"))
        parent = {
            "FAH_TEST_SECRET": "secret-value",
            "UNRELATED_VARIABLE": "must-not-leak",
            "FAH_EVENT_STORE": str(self.store.path),
            "TELEGRAM_BOT_TOKEN": "must-not-leak",
            "EVENT_JSON": "must-not-leak",
            "HOME": "/home/must-not-leak",
        }
        with mock.patch.dict(os.environ, parent, clear=False):
            self.publish(registry_path)
        environment = self.records(module_dir)[0]["env"]
        self.assertEqual(environment.get("FAH_TEST_SECRET"), "secret-value")
        self.assertIn("PATH", environment)
        self.assertIn("PYTHONPATH", environment)
        for leaked in (
            "UNRELATED_VARIABLE",
            "FAH_EVENT_STORE",
            "TELEGRAM_BOT_TOKEN",
            "EVENT_JSON",
            "HOME",
        ):
            self.assertNotIn(leaked, environment)

    def test_healthcheck_does_not_receive_required_secrets(self) -> None:
        probe = """\
import json
import os
import sys

if "--healthcheck" in sys.argv[1:]:
    with open("health-env.json", "w", encoding="utf-8") as handle:
        json.dump(dict(os.environ), handle)
    raise SystemExit(0)
raise SystemExit(0)
"""
        module_dir = self.module("probe", script=probe, required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("probe"))
        with mock.patch.dict(os.environ, {"FAH_TEST_SECRET": "secret-value"}, clear=False):
            self.publish(registry_path)
        health_env = json.loads((module_dir / "health-env.json").read_text(encoding="utf-8"))
        self.assertNotIn("FAH_TEST_SECRET", health_env)

    def test_secret_values_are_redacted_in_store_and_delivery(self) -> None:
        module_dir = self.module("env", required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("env"))
        with mock.patch.dict(os.environ, {"FAH_TEST_SECRET": "super-secret-value"}, clear=False):
            self.publish(registry_path, dict(EVENT, detail="token super-secret-value"))
        content = self.store.path.read_text(encoding="utf-8")
        self.assertNotIn("super-secret-value", content)
        received = self.records(module_dir)[0]["event"]
        self.assertEqual(received["detail"], "token ***")

    def test_secret_values_are_redacted_from_relayed_output(self) -> None:
        self.module("leaky", script=LEAK_SCRIPT, required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("leaky"))
        stdout = io.StringIO()
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, {"FAH_TEST_SECRET": "super-secret-value"}, clear=False), \
             redirect_stdout(stdout), redirect_stderr(stderr):
            result = self.publish(registry_path)
        self.assertEqual(result.modules[0].status, "delivered")
        output = stdout.getvalue() + stderr.getvalue()
        self.assertNotIn("super-secret-value", output)
        self.assertIn("***", output)

    def test_duplicate_stderr_redacts_identity_from_payload(self) -> None:
        # identity (id/run_id) приходит из payload продюсера: дубликат-строка
        # в stderr не печатает известные секреты и типовые токены даже для
        # legacy-строки store, записанной до redaction (сырой id в JSONL).
        # Такая строка живёт в store, поэтому проверяем ИМЕННО печать, а не
        # normalize_event: без redact на печати тест падает.
        self.module("probe", required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("probe"))
        raw_id = "run-1 hidden-secret-123"
        payload = dict(EVENT, id=raw_id)
        # Legacy-запись: сырой id в JSONL, как её оставил старый writer до
        # redaction в store. normalize_event нового payload такой id уже
        # отредактировал бы (секрет в env), поэтому duplicate-строку берём
        # именно из append над legacy-store с пустыми secret_values.
        legacy = {
            "schema": "fah-event/v1",
            "type": EVENT["type"],
            "title": EVENT["title"],
            "detail": EVENT["detail"],
            "url": EVENT["url"],
            "source": EVENT["source"],
            "received_at": "2026-01-01T00:00:00.000Z",
            "id": raw_id,
        }
        self.store.path.parent.mkdir(parents=True, exist_ok=True)
        self.store.path.write_text(
            json.dumps(legacy, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        duplicate = self.store.append(payload, secret_values=())
        self.assertFalse(duplicate.appended)
        self.assertEqual(duplicate.event["id"], raw_id)
        bus = EventBus(self.store, registry_path=registry_path)
        # На печати дубликата секрет уже известен (env): без redact в
        # bus._deliver сырой id попал бы в stderr — тест обязан упасть.
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, {"FAH_TEST_SECRET": "hidden-secret-123"}, clear=False), \
             redirect_stderr(stderr):
            bus._deliver(duplicate, bus._load_registry())
        self.assertIn("duplicate", stderr.getvalue())
        self.assertNotIn("hidden-secret-123", stderr.getvalue())
        self.assertIn("***", stderr.getvalue())

    def test_duplicate_stderr_redacts_identity_token_from_payload(self) -> None:
        # identity (id) приходит из payload продюсера: дубликат-строка в stderr
        # не печатает типовые токены даже после нормализации в store.
        self.module("probe", required_secrets=["FAH_TEST_SECRET"])
        registry_path = self.registry(registry_entry("probe"))
        payload = dict(
            EVENT,
            id="run-1 https://x.example/cb?token=super-secret-value",
        )
        self.publish(registry_path, payload)
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, {"FAH_TEST_SECRET": "super-secret-value"}, clear=False), \
             redirect_stderr(stderr):
            second = self.publish(registry_path, payload)
        self.assertFalse(second.append.appended)
        self.assertIn("duplicate", stderr.getvalue())
        self.assertNotIn("super-secret-value", stderr.getvalue())
        self.assertIn("***", stderr.getvalue())


class HelloExportTest(BusTestCase):
    def test_hello_export_receives_event_and_writes_export_file(self) -> None:
        export_path = self.base / "export" / "hello.jsonl"
        with mock.patch.dict(
            os.environ, {"FAH_HELLO_EXPORT_OUT": str(export_path)}, clear=False
        ):
            bus = EventBus(self.store, registry_path=ROOT / "modules.json")
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                result = bus.publish(
                    {"type": "publish_dispatched", "title": "hello", "id": "hello-1",
                     "TELEGRAM_BOT_TOKEN": "must-not-leak"}
                )
        statuses = {item.module: item.status for item in result.modules}
        self.assertEqual(statuses["hello-export"], "delivered")
        # console тоже подписан и рендерит событие, telegram без секретов пропущен.
        self.assertEqual(statuses["console"], "delivered")
        self.assertEqual(statuses["telegram"], "missing-secrets")
        self.assertIn("[publish_dispatched] hello", stdout.getvalue())
        lines = export_path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 1)
        exported = json.loads(lines[0])
        self.assertEqual(exported["id"], "hello-1")
        self.assertEqual(exported["type"], "publish_dispatched")
        self.assertNotIn("must-not-leak", export_path.read_text(encoding="utf-8"))
        self.assertNotIn("must-not-leak", self.store.path.read_text(encoding="utf-8"))


class ModuleRegistryHealthTest(BusTestCase):
    def test_healthchecks_report_healthy_unhealthy_and_disabled(self) -> None:
        self.module("sick", script=UNHEALTHY_SCRIPT)
        self.module("working")
        self.module("off", enabled=False)
        registry_path = self.registry(
            registry_entry("sick"),
            registry_entry("working"),
            registry_entry("off"),
        )
        registry = ModuleRegistry.load(registry_path)
        statuses = {result.module: result.status for result in registry.healthchecks()}
        self.assertEqual(statuses, {
            "sick": "unhealthy",
            "working": "healthy",
            "off": "disabled",
        })


class ExecutorHealthcheckCommandTest(unittest.TestCase):
    """Строковая command-healthcheck не выполняется через shell."""

    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.directory = Path(self.tempdir.name)
        (self.directory / "run.py").write_text(
            "import sys\n"
            "raise SystemExit(0 if sys.argv[1:] == ['--healthcheck'] else 1)\n",
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_simple_command_string_still_works(self) -> None:
        module = SimpleNamespace(
            healthcheck={
                "type": "command",
                "command": f"{shlex.quote(sys.executable)} run.py --healthcheck",
            }
        )
        self.assertTrue(executor.check_health(module, self.directory))

    def test_shell_metacharacters_are_literal_arguments_not_commands(self) -> None:
        pwned = self.directory / "pwned"
        module = SimpleNamespace(
            healthcheck={
                "type": "command",
                "command": (
                    f"{shlex.quote(sys.executable)} run.py --healthcheck; touch {pwned}"
                ),
            }
        )
        self.assertFalse(executor.check_health(module, self.directory))
        self.assertFalse(pwned.exists())


if __name__ == "__main__":
    unittest.main()
