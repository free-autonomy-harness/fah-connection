"""telegram-digest: фильтр, окно, дедуп, MarkdownV2 и fail-safe state без сети."""
from __future__ import annotations

import contextlib
import dataclasses
import io
import itertools
import json
import os
import random
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "modules" / "telegram-digest"))

from connectors.telegram import send  # noqa: E402
from fah_connection.bus import EventBus  # noqa: E402
from fah_connection.event_store import EventStore  # noqa: E402
from fah_connection.modules import ModuleRegistry  # noqa: E402
from telegram_digest import digest, render, state  # noqa: E402

TOKEN = "unit-test-token"
CHAT_ID = "unit-test-chat"
_IDS = itertools.count()


class FakeSender:
    """Фейковый транспорт: записывает вызовы, отдаёт заданные результаты."""

    def __init__(self, results: list[bool] | None = None) -> None:
        self.calls: list[dict] = []
        self.results = list(results or [])

    def __call__(self, token: str, chat_id: str, text: str, **kwargs) -> bool:
        self.calls.append({"token": token, "chat_id": chat_id, "text": text, **kwargs})
        return self.results.pop(0) if self.results else True


def make_event(kind: str = "agent_failed", *, event_id: str | None = None, **overrides):
    event = {
        "id": event_id or f"{kind}-{next(_IDS)}",
        "type": kind,
        "title": f"{kind} title",
        "detail": "",
        "url": "",
        "source": "harness",
        "received_at": "2026-12-19T10:00:00.000Z",
    }
    event.update(overrides)
    return event


@contextlib.contextmanager
def digest_env(**extra):
    """Изолированный TMPDIR (state) + фиктивные telegram-переменные."""
    with tempfile.TemporaryDirectory() as directory:
        env = {
            "TMPDIR": directory,
            "TELEGRAM_BOT_TOKEN": TOKEN,
            "TELEGRAM_CHAT_ID": CHAT_ID,
        }
        env.update(extra)
        with mock.patch.dict(os.environ, env, clear=False):
            yield Path(directory)


def read_state() -> dict:
    path = state.state_path(CHAT_ID)
    return json.loads(path.read_text(encoding="utf-8"))


class FilterTest(unittest.TestCase):
    def test_non_included_type_is_skipped_without_state(self) -> None:
        with digest_env():
            sender = FakeSender()
            self.assertFalse(digest.consume(make_event("export_completed"), sender=sender))
            self.assertEqual(sender.calls, [])
            self.assertFalse(state.state_path(CHAT_ID).exists())

    def test_missing_secrets_is_skipped_without_state_or_send(self) -> None:
        with digest_env(TELEGRAM_BOT_TOKEN="", TELEGRAM_CHAT_ID=""):
            sender = FakeSender()
            self.assertFalse(digest.consume(make_event("daily_digest"), sender=sender))
            self.assertEqual(sender.calls, [])
            self.assertFalse(state.state_path(CHAT_ID).exists())


class DedupTest(unittest.TestCase):
    def test_duplicate_event_is_not_sent_twice(self) -> None:
        with digest_env():
            sender = FakeSender()
            event = make_event("daily_digest", event_id="dup-1")
            self.assertTrue(digest.consume(event, now=100.0, sender=sender))
            self.assertEqual(len(sender.calls), 1)
            self.assertFalse(digest.consume(event, now=101.0, sender=sender))
            self.assertEqual(len(sender.calls), 1)
            self.assertIn("dup-1", read_state()["seen"])

    def test_pending_duplicate_is_not_appended_and_flush_retries(self) -> None:
        with digest_env():
            sender = FakeSender([False, True])
            event = make_event("daily_digest", event_id="retry-1")
            self.assertFalse(digest.consume(event, now=100.0, sender=sender))
            document = read_state()
            self.assertEqual([item["id"] for item in document["pending"]], ["retry-1"])
            # Неудача снимает id с дедупа: повторная доставка повторит отправку.
            self.assertNotIn("retry-1", document["seen"])
            self.assertTrue(digest.consume(event, now=101.0, sender=sender))
            document = read_state()
            self.assertEqual(document["pending"], [])
            self.assertIn("retry-1", document["seen"])
            self.assertEqual(len(sender.calls), 2)


class FlushTest(unittest.TestCase):
    def test_daily_digest_flushes_immediately(self) -> None:
        with digest_env():
            sender = FakeSender()
            self.assertTrue(digest.consume(make_event("daily_digest"), now=1.0, sender=sender))
            self.assertEqual(len(sender.calls), 1)
            self.assertIn("daily\\_digest", sender.calls[0]["text"])
            self.assertEqual(sender.calls[0]["parse_mode"], "MarkdownV2")
            self.assertEqual(sender.calls[0]["attempts"], 2)

    def test_twentieth_event_flushes(self) -> None:
        with digest_env():
            sender = FakeSender()
            for index in range(19):
                self.assertTrue(
                    digest.consume(make_event(event_id=f"e-{index}"), now=1.0, sender=sender)
                )
            self.assertEqual(sender.calls, [])
            self.assertTrue(digest.consume(make_event(event_id="e-19"), now=1.0, sender=sender))
            self.assertEqual(len(sender.calls), 1)
            self.assertIn("20 событий", sender.calls[0]["text"])
            self.assertEqual(read_state()["pending"], [])

    def test_hour_window_flushes(self) -> None:
        with digest_env():
            sender = FakeSender()
            base = 1_000_000.0
            self.assertTrue(digest.consume(make_event(event_id="w-1"), now=base, sender=sender))
            self.assertTrue(
                digest.consume(make_event(event_id="w-2"), now=base + 3599, sender=sender)
            )
            self.assertEqual(sender.calls, [])
            self.assertTrue(
                digest.consume(make_event(event_id="w-3"), now=base + 3600, sender=sender)
            )
            self.assertEqual(len(sender.calls), 1)
            self.assertIn("3 события", sender.calls[0]["text"])


class RenderTest(unittest.TestCase):
    def test_md_escape_covers_every_special(self) -> None:
        for char in "\\_*[]()~`>#+-=|{}.!":
            with self.subTest(char=char):
                self.assertEqual(render.md_escape(char), "\\" + char)
        self.assertEqual(render.md_escape("plain 1"), "plain 1")

    def test_groups_are_rendered_with_cap_and_order(self) -> None:
        pending = [
            state.summary(make_event("agent_failed", title=f"fail {index}",
                                     received_at=f"2026-12-19T10:0{index}:00.000Z"))
            for index in range(7)
        ]
        pending.append(state.summary(make_event("daily_digest", title="daily")))
        text = render.render_digest(pending, window_started=0.0, now=3600.0)
        self.assertLess(text.index("❌"), text.index("📊"))
        self.assertIn("❌ *agent\\_failed* \\(7\\)", text)
        self.assertIn("📊 *daily\\_digest* \\(1\\)", text)
        self.assertIn("… и ещё 2", text)
        self.assertEqual(text.count("• "), 6)
        # Внутри группы - по received_at.
        self.assertLess(text.index("fail 0"), text.index("fail 4"))

    def test_truncates_to_max_text_length(self) -> None:
        pending = []
        for kind in ("agent_failed", "daily_digest", "publish_dispatched", "export_completed"):
            for index in range(5):
                pending.append(
                    state.summary(
                        make_event(kind, event_id=f"long-{kind}-{index}",
                                   title="очень длинный заголовок. " * 50)
                    )
                )
        text = render.render_digest(pending, window_started=0.0, now=3600.0)
        self.assertGreater(len(pending), 0)
        self.assertLessEqual(len(text), send.MAX_TEXT_LENGTH)
        self.assertTrue(text.endswith("…"))
        self.assertFalse(text.endswith("\\…"))


def mdv2_problems(text: str) -> list[str]:
    """Оракул: непарные MarkdownV2-маркеры и висячий escape в строке."""
    problems: list[str] = []
    stack: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char == "\\":
            if index + 1 >= len(text):
                problems.append("dangling escape")
                break
            index += 2
            continue
        if char in "*_~`":
            if stack and stack[-1] == char:
                stack.pop()
            else:
                stack.append(char)
        elif char in "[(":
            stack.append(char)
        elif char in "])":
            opener = "[" if char == "]" else "("
            if stack and stack[-1] == opener:
                stack.pop()
            else:
                problems.append(f"unpaired {char}")
        index += 1
    problems.extend(f"unpaired {opener}" for opener in stack)
    return problems


class TruncateTest(unittest.TestCase):
    def test_truncate_prefers_line_then_word_boundary(self) -> None:
        self.assertEqual(render._truncate("first line\nsecond line", 15), "first line…")
        self.assertEqual(render._truncate("alpha beta gamma", 12), "alpha beta…")
        self.assertEqual(render._truncate("abcdefghij", 5), "abcd…")

    def test_truncate_keeps_the_limit_and_ellipsis(self) -> None:
        for limit in range(1, 30):
            with self.subTest(limit=limit):
                result = render._truncate("x" * 100, limit)
                self.assertLessEqual(len(result), limit)
                self.assertTrue(result.endswith("…"))
        self.assertEqual(render._truncate("abc", 0), "")

    def test_truncate_never_leaves_an_unpaired_bold_marker(self) -> None:
        # Регрессия F1: разрез внутри '*...*' оставлял непарный '*'.
        text = "📬 *FAH digest* · окно"
        for limit in range(0, len(text) + 1):
            with self.subTest(limit=limit):
                self.assertEqual(mdv2_problems(render._truncate(text, limit)), [])

    def test_fuzz_unpaired_markers_are_balanced(self) -> None:
        rng = random.Random(12114)
        alphabet = list("*_[]()~`") + list("abc 12") + ["\\", "\n", "```"]
        for case in range(600):
            text = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 90)))
            limit = rng.randint(0, len(text) + 5)
            with self.subTest(case=case, text=text, limit=limit):
                result = render._truncate(text, limit)
                self.assertLessEqual(len(result), limit)
                if limit <= 0:
                    self.assertEqual(result, "")
                elif len(text) <= limit:
                    self.assertEqual(result, text)
                else:
                    self.assertTrue(result.endswith("…"))
                    self.assertEqual(mdv2_problems(result), [])

    def test_every_limit_of_a_real_digest_is_balanced(self) -> None:
        pending = []
        for kind in ("agent_failed", "daily_digest", "publish_dispatched", "export_completed"):
            for index in range(5):
                pending.append(
                    state.summary(
                        make_event(
                            kind,
                            event_id=f"md-{kind}-{index}",
                            title="тик * и [скобка] (и `бэктик` ~ " * 8,
                            detail="line one\nline two *",
                            url="https://example.test/a_(b)*c",
                        )
                    )
                )
        full = render.render_digest(pending, window_started=0.0, now=3600.0)
        self.assertGreater(len(full), 500)
        for limit in range(1, len(full) + 1):
            with self.subTest(limit=limit):
                result = render._truncate(full, limit)
                self.assertLessEqual(len(result), limit)
                self.assertEqual(mdv2_problems(result), [])


class StateFailSafeTest(unittest.TestCase):
    def test_corrupt_state_is_quarantined_and_start_fresh(self) -> None:
        with digest_env():
            path = state.state_path(CHAT_ID)
            path.parent.mkdir(parents=True)
            path.write_bytes(b"{not json")
            sender = FakeSender()
            self.assertTrue(digest.consume(make_event("daily_digest"), sender=sender))
            self.assertEqual(len(sender.calls), 1)
            corrupt = path.with_name(path.name + ".corrupt")
            self.assertEqual(corrupt.read_bytes().strip(), b"{not json")
            self.assertEqual(json.loads(path.read_text())["version"], 1)

    def test_large_int_state_is_quarantined_and_delivery_continues(self) -> None:
        # Python 3.11+: int-литерал > 4300 цифр кидает сырой ValueError мимо
        # JSONDecodeError: state должен карантиниться, а не блокировать доставку.
        with digest_env():
            path = state.state_path(CHAT_ID)
            path.parent.mkdir(parents=True)
            raw = (
                b'{"version":1,"window_started":1.0,"pending":[],"seen":{"x":'
                + b"9" * 5000
                + b"}}"
            )
            path.write_bytes(raw)
            sender = FakeSender()
            self.assertTrue(digest.consume(make_event("daily_digest"), sender=sender))
            self.assertEqual(len(sender.calls), 1)
            corrupt = path.with_name(path.name + ".corrupt")
            self.assertEqual(corrupt.read_bytes().strip(), raw.strip())
            self.assertEqual(json.loads(path.read_text())["version"], 1)

    def test_deeply_nested_state_is_quarantined_and_delivery_continues(self) -> None:
        # Глубокая вложенность: json.loads кидает RecursionError мимо JSONDecodeError.
        with digest_env():
            path = state.state_path(CHAT_ID)
            path.parent.mkdir(parents=True)
            depth = 100_000
            raw = b'{"x":' + b"[" * depth + b"]" * depth + b"}"
            path.write_bytes(raw)
            sender = FakeSender()
            self.assertTrue(digest.consume(make_event("daily_digest"), sender=sender))
            self.assertEqual(len(sender.calls), 1)
            corrupt = path.with_name(path.name + ".corrupt")
            self.assertTrue(corrupt.exists())
            self.assertEqual(json.loads(path.read_text())["version"], 1)

    def test_state_and_directory_permissions_are_private(self) -> None:
        with digest_env():
            sender = FakeSender()
            self.assertTrue(digest.consume(make_event("daily_digest"), sender=sender))
            path = state.state_path(CHAT_ID)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(path.parent.stat().st_mode & 0o777, 0o700)

    def test_symlink_state_is_refused_without_touching_victim(self) -> None:
        with digest_env() as directory:
            victim = directory / "victim.txt"
            victim.write_text("secret-original", encoding="utf-8")
            path = state.state_path(CHAT_ID)
            path.parent.mkdir(parents=True)
            path.symlink_to(victim)
            sender = FakeSender()
            self.assertFalse(digest.consume(make_event("daily_digest"), sender=sender))
            self.assertEqual(sender.calls, [])
            self.assertEqual(victim.read_text(encoding="utf-8"), "secret-original")
            self.assertFalse(path.with_name(path.name + ".corrupt").exists())
            # После удаления подсаженного symlink нормальный state работает.
            path.unlink()
            self.assertTrue(digest.consume(make_event("daily_digest"), sender=sender))
            self.assertEqual(len(sender.calls), 1)
            self.assertTrue(path.is_file() and not path.is_symlink())
            self.assertEqual(json.loads(path.read_text())["version"], 1)

    def test_symlink_state_directory_is_refused(self) -> None:
        with digest_env() as directory:
            elsewhere = directory / "elsewhere"
            elsewhere.mkdir()
            victim = elsewhere / "victim.txt"
            victim.write_text("untouched", encoding="utf-8")
            state.state_dir().symlink_to(elsewhere)
            sender = FakeSender()
            self.assertFalse(digest.consume(make_event("daily_digest"), sender=sender))
            self.assertEqual(sender.calls, [])
            self.assertEqual(victim.read_text(encoding="utf-8"), "untouched")
            self.assertEqual(list(elsewhere.iterdir()), [victim])

    def test_huge_json_number_does_not_crash_consume(self) -> None:
        # 400 цифр: json.loads проходит, но float(value) даёт OverflowError.
        with digest_env():
            path = state.state_path(CHAT_ID)
            path.parent.mkdir(parents=True)
            raw = (
                b'{"version":1,"window_started":1.0,"pending":[],"seen":{"x":'
                + b"9" * 400
                + b"}}"
            )
            path.write_bytes(raw)
            sender = FakeSender()
            self.assertTrue(digest.consume(make_event("daily_digest"), sender=sender))
            self.assertEqual(len(sender.calls), 1)
            self.assertEqual(json.loads(path.read_text())["version"], 1)

    def test_state_is_bounded(self) -> None:
        with digest_env():
            sender = FakeSender([False] * 60)
            for index in range(60):
                digest.consume(make_event(event_id=f"big-{index}"), now=1.0, sender=sender)
            path = state.state_path(CHAT_ID)
            document = json.loads(path.read_text())
            self.assertLessEqual(len(document["pending"]), state.MAX_PENDING)
            self.assertLessEqual(len(document["seen"]), state.MAX_SEEN)
            self.assertLessEqual(path.stat().st_size, state.MAX_STATE_BYTES)

    def test_unwritable_state_directory_is_skipped(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            blocker = Path(directory) / "blocker"
            blocker.write_text("x", encoding="utf-8")
            with mock.patch.dict(
                os.environ,
                {
                    "TMPDIR": str(blocker / "sub"),
                    "TELEGRAM_BOT_TOKEN": TOKEN,
                    "TELEGRAM_CHAT_ID": CHAT_ID,
                },
                clear=False,
            ):
                sender = FakeSender()
                self.assertFalse(digest.consume(make_event("daily_digest"), sender=sender))
                self.assertEqual(sender.calls, [])


class StateSizeInvariantTest(unittest.TestCase):
    """state ≤64 KiB гарантируется и при одном pending, и при длинных id."""

    def test_short_id_is_stable_and_within_the_field_limit(self) -> None:
        key = "z" * 1000
        self.assertEqual(state.short_id(key), state.short_id(key))
        self.assertNotEqual(state.short_id(key), state.short_id("z" * 999))
        self.assertLessEqual(len(state.short_id(key)), state.MAX_FIELD_CHARS)
        self.assertEqual(state.short_id("short-id"), "short-id")
        self.assertTrue(state.short_id(key).startswith("sha256:"))

    def test_bounded_guarantees_the_limit_with_a_single_pending(self) -> None:
        huge = "x" * (state.MAX_STATE_BYTES * 2)
        document = {
            "version": state.STATE_VERSION,
            "window_started": 1.0,
            "pending": [
                {
                    "id": huge,
                    "title": huge,
                    "detail": huge,
                    "url": huge,
                    "source": huge,
                    "received_at": huge,
                }
            ],
            "seen": {},
        }
        result = state.bounded(document)
        self.assertLessEqual(len(state._encode(result)), state.MAX_STATE_BYTES)
        self.assertLessEqual(len(result["pending"][0]["id"]), state.MAX_FIELD_CHARS)

    def test_bounded_never_breaks_out_with_one_pending(self) -> None:
        # Искусственно маленький лимит: даже один pending обязан уложиться в него
        # (сжатие полей), а не выйти из цикла с превышением.
        document = {
            "version": state.STATE_VERSION,
            "window_started": 1.0,
            "pending": [
                {
                    "id": "p-1",
                    "title": "t" * state.MAX_FIELD_CHARS,
                    "detail": "d" * state.MAX_FIELD_CHARS,
                }
            ],
            "seen": {},
        }
        with mock.patch.object(state, "MAX_STATE_BYTES", 256):
            result = state.bounded(document)
            self.assertLessEqual(len(state._encode(result)), 256)

    def test_bounded_guarantees_the_limit_with_many_long_seen_keys(self) -> None:
        huge = "s" * 1000
        document = {
            "version": state.STATE_VERSION,
            "window_started": 1.0,
            "pending": [{"id": "p-1", "title": "queued"}],
            "seen": {f"{huge}-{index}": float(index) for index in range(state.MAX_SEEN)},
        }
        result = state.bounded(document)
        self.assertLessEqual(len(state._encode(result)), state.MAX_STATE_BYTES)
        self.assertLessEqual(len(result["seen"]), state.MAX_SEEN)

    def test_huge_event_id_is_deduped_across_runs(self) -> None:
        # В state id лёг нормализованным; повторный запуск с тем же длинным id
        # обязан вычислить тот же короткий ключ и не отправить дайджест снова.
        with digest_env():
            sender = FakeSender()
            event = make_event("daily_digest", event_id="e" * 200_000)
            self.assertTrue(digest.consume(event, now=100.0, sender=sender))
            self.assertFalse(digest.consume(event, now=101.0, sender=sender))
            self.assertEqual(len(sender.calls), 1)

    def test_consume_with_huge_event_id_keeps_state_under_limit(self) -> None:
        with digest_env():
            sender = FakeSender([False])
            event = make_event("daily_digest", event_id="e" * 200_000)
            self.assertFalse(digest.consume(event, now=100.0, sender=sender))
            path = state.state_path(CHAT_ID)
            self.assertLessEqual(path.stat().st_size, state.MAX_STATE_BYTES)
            document = json.loads(path.read_text(encoding="utf-8"))
            for item in document["pending"]:
                self.assertLessEqual(len(item["id"]), state.MAX_FIELD_CHARS)
            for key in document["seen"]:
                self.assertLessEqual(len(key), state.MAX_FIELD_CHARS)

    def test_legacy_oversized_state_is_normalized_on_next_save(self) -> None:
        with digest_env():
            path = state.state_path(CHAT_ID)
            path.parent.mkdir(parents=True)
            huge = "y" * 200_000
            path.write_text(
                json.dumps(
                    {
                        "version": state.STATE_VERSION,
                        "window_started": 1.0,
                        "pending": [{"id": huge, "title": "legacy"}],
                        "seen": {huge: 2.0},
                    }
                ),
                encoding="utf-8",
            )
            self.assertGreater(path.stat().st_size, state.MAX_STATE_BYTES)
            self.assertTrue(
                digest.consume(make_event("agent_failed"), now=2.0, sender=FakeSender())
            )
            self.assertLessEqual(path.stat().st_size, state.MAX_STATE_BYTES)
            document = json.loads(path.read_text(encoding="utf-8"))
            self.assertTrue(all(len(key) <= state.MAX_FIELD_CHARS for key in document["seen"]))
            self.assertTrue(
                all(len(item["id"]) <= state.MAX_FIELD_CHARS for item in document["pending"])
            )


class EffectiveEnabledTest(unittest.TestCase):
    """Итоговый флаг enabled = modules.json AND module.yml (fail-closed)."""

    def _registry(self, *, enabled: bool) -> ModuleRegistry:
        return ModuleRegistry.from_dict(
            {
                "version": 1,
                "modules": [
                    {
                        "name": "telegram-digest",
                        "repo": "free-autonomy-harness/fah-connection",
                        "manifest": "modules/telegram-digest/module.yml",
                        "enabled": enabled,
                    }
                ],
            },
            registry_dir=ROOT,
        )

    def _dispatch(self, registry: ModuleRegistry) -> list[tuple[str, str]]:
        event = make_event("daily_digest", event_id="enabled-1")
        env = {"TELEGRAM_BOT_TOKEN": TOKEN, "TELEGRAM_CHAT_ID": CHAT_ID}
        results = registry.dispatch(event, parent_env=env)
        return [(result.module, result.status) for result in results]

    def test_shipped_module_is_effectively_disabled(self) -> None:
        registry = ModuleRegistry.load(ROOT / "modules.json")
        entry = next(entry for entry in registry.entries if entry.name == "telegram-digest")
        self.assertFalse(entry.enabled)
        self.assertFalse(entry.module.enabled)
        self.assertFalse(entry.effective_enabled)

    def test_disabled_registry_entry_is_not_executed(self) -> None:
        with digest_env():
            self.assertEqual(
                self._dispatch(self._registry(enabled=False)),
                [("telegram-digest", "disabled")],
            )
            directory = Path(os.environ["TMPDIR"]) / state.STATE_DIR_NAME
            self.assertEqual(list(directory.glob("*")) if directory.exists() else [], [])

    def test_manifest_disabled_wins_even_if_registry_is_enabled(self) -> None:
        with digest_env():
            self.assertEqual(
                self._dispatch(self._registry(enabled=True)),
                [("telegram-digest", "disabled")],
            )
            directory = Path(os.environ["TMPDIR"]) / state.STATE_DIR_NAME
            self.assertEqual(list(directory.glob("*")) if directory.exists() else [], [])


class TransportExtensionTest(unittest.TestCase):
    def test_parse_mode_is_optional_in_the_payload(self) -> None:
        response = mock.MagicMock()
        response.read.return_value = b'{"ok": true}'
        response.__enter__.return_value = response
        with mock.patch.object(send.urllib.request, "urlopen", return_value=response) as urlopen:
            send.send_message(TOKEN, CHAT_ID, "text")
            default_payload = json.loads(urlopen.call_args.args[0].data)
            send.send_message(TOKEN, CHAT_ID, "text", parse_mode="MarkdownV2")
            parsed_payload = json.loads(urlopen.call_args.args[0].data)
        self.assertNotIn("parse_mode", default_payload)
        self.assertEqual(parsed_payload["parse_mode"], "MarkdownV2")

    def test_send_with_retry_passes_parse_mode(self) -> None:
        with mock.patch.object(send, "send_message", return_value={"ok": True}) as mocked:
            self.assertTrue(
                send.send_with_retry(TOKEN, CHAT_ID, "text", attempts=1, parse_mode="MarkdownV2")
            )
        mocked.assert_called_once_with(TOKEN, CHAT_ID, "text", parse_mode="MarkdownV2")


class RedactionTest(unittest.TestCase):
    def test_logs_do_not_expose_token_or_chat_id(self) -> None:
        token = "very-secret-token-123"
        chat = "very-secret-chat-456"
        with digest_env(TELEGRAM_BOT_TOKEN=token, TELEGRAM_CHAT_ID=chat):
            stdout, stderr = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                digest.consume(make_event("export_completed"), sender=FakeSender())
                digest.consume(
                    make_event("daily_digest", title=token), sender=FakeSender([False])
                )
            output = stdout.getvalue() + stderr.getvalue()
        self.assertNotIn(token, output)
        self.assertNotIn(chat, output)


class MainTest(unittest.TestCase):
    def test_empty_stdin_is_skipped(self) -> None:
        with mock.patch.object(sys, "stdin", io.StringIO("")):
            self.assertEqual(digest.main([]), digest.EXIT_SKIPPED)

    def test_invalid_json_is_error(self) -> None:
        with mock.patch.object(sys, "stdin", io.StringIO("not-json")):
            self.assertEqual(digest.main([]), digest.EXIT_ERROR)

    def test_healthcheck_mode(self) -> None:
        with mock.patch.object(digest, "healthcheck", return_value=True):
            self.assertEqual(digest.main(["--healthcheck"]), 0)
        with mock.patch.object(digest, "healthcheck", return_value=False):
            self.assertEqual(digest.main(["--healthcheck"]), 1)

    def test_healthcheck_is_local_and_checks_writable_state_dir(self) -> None:
        with digest_env():
            self.assertTrue(digest.healthcheck())
        with tempfile.TemporaryDirectory() as directory:
            blocker = Path(directory) / "blocker"
            blocker.write_text("x", encoding="utf-8")
            with mock.patch.dict(os.environ, {"TMPDIR": str(blocker / "sub")}, clear=False):
                self.assertFalse(digest.healthcheck())


class BusIntegrationTest(unittest.TestCase):
    """Шина на main: EventBus.publish с временными store/registry."""

    def _registry(self) -> ModuleRegistry:
        # Реальные флаги модуля выключены (см. EffectiveEnabledTest); здесь
        # интеграцию шины проверяем с принудительно включённым модулем.
        shipped = ModuleRegistry.load(ROOT / "modules.json")
        entry = next(entry for entry in shipped.entries if entry.name == "telegram-digest")
        forced = dataclasses.replace(
            entry, enabled=True, module=dataclasses.replace(entry.module, enabled=True)
        )
        return ModuleRegistry([forced])

    def _publish(self, event: dict, **env: str) -> list[tuple[str, str]]:
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.dict(os.environ, {"TMPDIR": directory, **env}, clear=False):
                bus = EventBus(
                    EventStore(Path(directory) / "events.jsonl"),
                    registry=self._registry(),
                )
                result = bus.publish(event)
        return [(module.module, module.status) for module in result.modules]

    def test_event_outside_filter_is_skipped(self) -> None:
        statuses = self._publish(
            {"type": "export_completed", "title": "export", "id": "export-1"},
            TELEGRAM_BOT_TOKEN="dummy",
            TELEGRAM_CHAT_ID="dummy",
        )
        self.assertEqual(statuses, [("telegram-digest", "skipped")])

    def test_missing_secrets_is_reported(self) -> None:
        statuses = self._publish(
            {"type": "daily_digest", "title": "daily", "id": "daily-1"},
            TELEGRAM_BOT_TOKEN="",
            TELEGRAM_CHAT_ID="",
        )
        self.assertEqual(statuses, [("telegram-digest", "missing-secrets")])


if __name__ == "__main__":
    unittest.main()
