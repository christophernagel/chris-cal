"""Unit tests for Chriscal taste engine, email ticket importer, and Monday digest."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from email_taste_importer import parse_email_dict, scan_json_emails
from taste_profile import (
    default_taste_profile,
    format_taste_context_for_prompt,
    ingest_attended_events,
    score_event_taste,
    select_curated_slate,
)
from weekly_digest import build_weekly_digest

LA_TZ = ZoneInfo("America/Los_Angeles")


class TestEmailTasteImporter(unittest.TestCase):
    def test_parses_la_ticket_receipts_and_ignores_noise(self) -> None:
        emails = [
            {
                "from": "tickets@dice.fm",
                "subject": "Your tickets for Floating Points (Live) at Zebulon",
                "date": "Fri, 14 Nov 2025 19:00:00 -0800",
                "body": "Order #9921. Doors open 8 PM at Zebulon. Live modular synth & ambient set.",
            },
            {
                "from": "boxoffice@americancinematheque.com",
                "subject": "Order Confirmation: Stalker (35mm Restoration) — Aero Theatre",
                "date": "Sun, 18 Jan 2026 17:30:00 -0800",
                "body": "General Admission ticket confirmation at Aero Theatre in Santa Monica. 35mm print.",
            },
            {
                "from": "noreply@uber.com",
                "subject": "Your Uber Eats receipt",
                "date": "Mon, 19 Jan 2026 12:00:00 -0800",
                "body": "Thanks for ordering lunch.",
            },
            {
                "from": "newsletter@eventbrite.com",
                "subject": "Weekly newsletter: on sale soon in LA",
                "date": "Tue, 20 Jan 2026 09:00:00 -0800",
                "body": "Unsubscribe anytime.",
            },
        ]

        parsed = [r for r in (parse_email_dict(e) for e in emails) if r is not None]
        self.assertEqual(len(parsed), 2)
        self.assertEqual(parsed[0]["venue"], "Zebulon")
        self.assertEqual(parsed[0]["category"], "music_performance")
        self.assertIn("ambient", parsed[0]["keywords"])
        self.assertEqual(parsed[1]["venue"], "Aero Theatre")
        self.assertEqual(parsed[1]["category"], "film_screening")
        self.assertIn("35mm", parsed[1]["keywords"])

    def test_scan_json_emails_deduplicates_on_ingest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            json_path = Path(tmp) / "emails.json"
            profile_path = Path(tmp) / "taste_profile.json"
            json_path.write_text(
                json.dumps(
                    [
                        {
                            "from": "tickets@ra.co",
                            "subject": "Order Confirmation: Into The Woods Warehouse Night",
                            "date": "Sat, 10 Oct 2026 22:00:00 -0700",
                            "body": "Your ticket QR code for Into The Woods LA. Deep house and techno.",
                        },
                        {
                            "from": "tickets@ra.co",
                            "subject": "Reminder: Into The Woods Warehouse Night",
                            "date": "Sat, 10 Oct 2026 22:00:00 -0700",
                            "body": "Doors open tonight at Into The Woods LA.",
                        },
                    ]
                ),
                encoding="utf-8",
            )
            records = scan_json_emails(json_path)
            self.assertEqual(len(records), 2)
            summary = ingest_attended_events(
                records,
                profile=default_taste_profile(),
                source_label="test_json",
                save=True,
                path=profile_path,
            )
            # Duplicate order + reminder on same date/venue/title collapses to 1
            self.assertEqual(summary["attended_count"], 1)
            self.assertTrue(profile_path.exists())


class TestTasteScoringAndDigest(unittest.TestCase):
    def setUp(self) -> None:
        self.profile = default_taste_profile()
        ingest_attended_events(
            [
                {
                    "title": "Floating Points Modular Live",
                    "venue": "Zebulon",
                    "date": "2026-10-15",
                    "category": "music_performance",
                    "keywords": ["modular", "ambient", "vinyl"],
                },
                {
                    "title": "Stalker 35mm Print",
                    "venue": "Aero Theatre",
                    "date": "2026-11-02",
                    "category": "film_screening",
                    "keywords": ["35mm", "restoration"],
                },
            ],
            profile=self.profile,
            source_label="unit_test",
            save=False,
        )

    def test_balances_core_hits_and_stretch_picks(self) -> None:
        events = [
            {
                "id": 1,
                "title": "Ambient Modular Night",
                "description": "Live synthesizer and vinyl listening session",
                "venue_name": "Zebulon",
                "category": "music_performance",
                "zone": "silver_lake_echo_park",
                "auto_priority": 3,
                "is_free": False,
                "start_at": datetime(2026, 12, 17, 20, 0, tzinfo=LA_TZ),
                "source_url": "https://example.com/1",
            },
            {
                "id": 2,
                "title": "Playtime in 70mm Restoration",
                "description": "Rare 70mm archival print with curator intro",
                "venue_name": "Aero Theatre",
                "category": "film_screening",
                "zone": "santa_monica",
                "auto_priority": 3,
                "is_free": False,
                "start_at": datetime(2026, 12, 18, 19, 30, tzinfo=LA_TZ),
                "source_url": "https://example.com/2",
            },
            {
                "id": 3,
                "title": "Brutalist Concrete & Civic Landscape Symposium",
                "description": "Evening keynote and gallery reception",
                "venue_name": "SCI-Arc",
                "category": "talks_lectures",
                "zone": "west_hollywood_mid_city",
                "auto_priority": 3,
                "is_free": True,
                "start_at": datetime(2026, 12, 16, 19, 0, tzinfo=LA_TZ),
                "source_url": "https://example.com/3",
            },
            {
                "id": 4,
                "title": "Japanese Ceramics & Light Installation Opening",
                "description": "Museum curator walkthrough and courtyard reception",
                "venue_name": "Hammer Museum",
                "category": "visual_art",
                "zone": "westwood_wilshire",
                "auto_priority": 2,
                "is_free": True,
                "start_at": datetime(2026, 12, 19, 18, 0, tzinfo=LA_TZ),
                "source_url": "https://example.com/4",
            },
            {
                "id": 5,
                "title": "Desert Chamber Ensemble",
                "description": "Acoustic percussion and string quartet premiere",
                "venue_name": "Walt Disney Concert Hall",
                "category": "music_performance",
                "zone": "hollywood",
                "auto_priority": 3,
                "is_free": False,
                "start_at": datetime(2026, 12, 20, 19, 0, tzinfo=LA_TZ),
                "source_url": "https://example.com/5",
            },
            {
                "id": 6,
                "title": "Next Week Early Ticket: Pacific Light & Space",
                "description": "Retrospective opening preview",
                "venue_name": "Getty Center",
                "category": "visual_art",
                "zone": "westwood_wilshire",
                "auto_priority": 3,
                "is_free": True,
                "start_at": datetime(2026, 12, 24, 15, 0, tzinfo=LA_TZ),
                "source_url": "https://example.com/6",
            },
        ]

        zebulon_score = score_event_taste(events[0], self.profile)
        self.assertEqual(zebulon_score.tier, "core_hit")
        self.assertIn("Proven Venue", zebulon_score.reasons)

        hammer_score = score_event_taste(events[3], self.profile)
        self.assertGreater(hammer_score.stretch_score, 2.5)

        core, stretch = select_curated_slate(events[:5], profile=self.profile, limit=5)
        self.assertGreaterEqual(len(core), 2)
        self.assertGreaterEqual(len(stretch), 1)
        self.assertTrue(all(ts.is_stretch for _, ts in stretch))

        prompt_ctx = format_taste_context_for_prompt(self.profile)
        self.assertIn("Calibrated from 2 attended events", prompt_ctx)
        self.assertIn("[STRETCH]", prompt_ctx)

        digest = build_weekly_digest(
            events,
            week_start=date(2026, 12, 14),
            surf_report_text="SWELL OUTLOOK\nClean WNW swell fills in **chest to head high** by **Thursday the 17th**.",
            tide_summary="High: 5.1 ft at 8:14 AM | Low: -0.4 ft at 3:02 PM | Sunset: 4:46 PM",
            profile=self.profile,
        )
        self.assertIn("CHRISCAL", digest.html_body)
        self.assertIn("Stretch Your Range", digest.html_body)
        self.assertIn("Surf &amp; Tide Window", digest.html_body)
        self.assertIn("On the Horizon", digest.html_body)
        self.assertGreaterEqual(digest.core_count, 2)
        self.assertGreaterEqual(digest.stretch_count, 1)
        self.assertEqual(digest.horizon_count, 1)

    def test_report_generator_imports_without_anthropic_key(self) -> None:
        import os
        saved = os.environ.pop("ANTHROPIC_API_KEY", None)
        try:
            import importlib
            import report_generator
            importlib.reload(report_generator)
            self.assertTrue(callable(report_generator._format_events_summary))
        finally:
            if saved is not None:
                os.environ["ANTHROPIC_API_KEY"] = saved


if __name__ == "__main__":
    unittest.main()
