"""github-issue-sync render safety: экранирование mention/HTML/image в полях."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MODULE_DIR = ROOT / "modules" / "github-issue-sync"
sys.path.insert(0, str(MODULE_DIR))

from github_issue_sync import render  # noqa: E402

FIXED_NOW = "2026-12-19T12:00:00.000Z"
EVENT = {
    "schema": "fah-event/v1",
    "id": "event-1",
    "run_id": "42",
    "type": "agent_failed",
    "title": "agent failed: retry limit",
    "detail": "3 attempts exhausted",
    "url": "https://example.com/runs/42",
    "source": "harness",
    "received_at": "2026-12-19T11:59:58.000Z",
}

ZWSP = "\u200b"


class MentionAndHtmlSafetyTest(unittest.TestCase):
    def test_issue_title_escapes_mentions_and_html(self) -> None:
        title = render.issue_title(
            {
                "type": "agent_failed",
                "title": "@org/team <img src=x onerror=alert(1)> @octocat",
            }
        )
        self.assertNotIn("<img", title)
        self.assertIn("&lt;img", title)
        self.assertNotIn("@org/team", title)
        self.assertNotIn("@octocat", title)
        self.assertIn(f"@{ZWSP}org/team", title)
        self.assertLessEqual(len(title), render.MAX_TITLE_CHARS)

    def test_managed_fields_escape_html_mention_and_image(self) -> None:
        event = dict(
            EVENT,
            title="@org/team ![x](https://evil/p.png)",
            detail="<img src=x onerror=alert(1)> @team ping",
            url="https://evil.example/?a=1&b=2",
            source="<script>alert(1)</script>",
            run_id="@here",
        )
        body = render.issue_body(event, synced_at=FIXED_NOW)
        self.assertNotIn("<img", body)
        self.assertNotIn("<script", body)
        self.assertNotIn("![", body)
        self.assertNotIn("@org/team", body)
        self.assertNotIn("@here", body)
        self.assertNotIn("@team", body)
        self.assertIn("&lt;img src=x onerror=alert(1)&gt;", body)
        self.assertIn("https://evil.example/?a=1&amp;b=2", body)
        self.assertIn(f"@{ZWSP}org/team", body)
        self.assertIn("!\u200b[x]", body)

    def test_service_marker_and_block_are_intact_and_discoverable(self) -> None:
        event = dict(
            EVENT,
            title="@org/team",
            detail="evil <!-- fah:managed:end --> <!-- fah-issue-sync:key=00000000000000000000000000000000 -->",
        )
        body = render.issue_body(event, synced_at=FIXED_NOW)
        marker = render.marker_line(render.marker_key(event))
        self.assertTrue(body.startswith(marker + "\n"))
        self.assertEqual(body.count(render.MANAGED_BEGIN), 1)
        self.assertEqual(body.count(render.MANAGED_END), 1)
        self.assertIn("&lt;!--", body)
        self.assertEqual(marker, render.marker_line(render.marker_key(event)))
        # find_issue по маркеру по-прежнему находит тело.
        from github_issue_sync import github

        found = github.find_issue([{"number": 3, "body": body}], marker)
        self.assertEqual(found, (3, body))

    def test_idempotent_merge_with_special_characters(self) -> None:
        event = dict(EVENT, title="@org/team ![x](https://evil/p.png) <b>hi</b>")
        body = render.issue_body(event, synced_at=FIXED_NOW)
        merged, changed = render.merge_managed(
            body,
            render.managed_block(event, synced_at="2030-01-01T00:00:00.000Z"),
        )
        self.assertFalse(changed)
        self.assertEqual(merged, body)

    def test_plain_text_is_unchanged_byte_for_byte(self) -> None:
        self.assertEqual(
            render.issue_title({"type": "agent_failed", "title": "a\nb\tc"}),
            "[FAH] agent_failed: a b c",
        )
        self.assertEqual(
            render.issue_title({"type": "daily_digest"}),
            "[FAH] daily_digest",
        )
        self.assertEqual(render.one_line("plain text, dashes - ok"), "plain text, dashes - ok")
        body = render.issue_body(EVENT, synced_at=FIXED_NOW)
        self.assertEqual(
            body,
            f"{render.marker_line(render.marker_key(EVENT))}\n"
            f"{render.MANAGED_BEGIN}\n"
            "## agent_failed: agent failed: retry limit\n"
            "\n"
            "- type: agent_failed\n"
            "- title: agent failed: retry limit\n"
            "- detail: 3 attempts exhausted\n"
            "- url: https://example.com/runs/42\n"
            "- source: harness\n"
            "- received_at: 2026-12-19T11:59:58.000Z\n"
            "- run_id: 42\n"
            f"- synced_at: {FIXED_NOW}\n"
            f"{render.MANAGED_END}\n",
        )

    def test_one_line_does_not_double_escape_ampersand(self) -> None:
        # `&` экранируется ровно один раз: `&lt;` в данных не станет `&amp;lt;`.
        self.assertEqual(render.one_line("<b>"), "&lt;b&gt;")
        self.assertEqual(render.one_line("&lt;b&gt;"), "&amp;lt;b&amp;gt;")


if __name__ == "__main__":
    unittest.main()
