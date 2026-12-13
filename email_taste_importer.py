"""
chriscal email attendance & ticket importer.

Scans past ticket confirmations, RSVPs, and cultural event receipts from:
  1. IMAP (Gmail App Password or any IMAP inbox)
  2. Google Takeout `.mbox` archive
  3. Directory of `.eml` files
  4. Structured JSON array (compatible with Gmail API / Antigravity Gmail plugin)

Extracts event title, venue, date, category, and aesthetic keywords, deduplicates
order/reminder/receipt pairs, and calibrates `taste_profile.json`.

Usage:
  python email_taste_importer.py --mbox ~/Downloads/Takeout/Mail/Tickets.mbox
  python email_taste_importer.py --imap --days 730
  python email_taste_importer.py --json emails.json
  python email_taste_importer.py --mbox archive.mbox --dry-run
"""

from __future__ import annotations

import argparse
import email
import imaplib
import json
import mailbox
import os
import re
from datetime import datetime, timedelta
from email.header import decode_header
from email.message import Message
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

from taste_profile import detect_clusters, ingest_attended_events, load_taste_profile


# Ticketing platforms & LA cultural senders used for high-precision filtering
EVENT_SENDER_DOMAINS: tuple[str, ...] = (
    "eventbrite.com",
    "dice.fm",
    "ra.co",
    "residentadvisor.net",
    "ticketmaster.com",
    "livenation.com",
    "axs.com",
    "seetickets.us",
    "seetickets.com",
    "partiful.com",
    "lu.ma",
    "luma-mail.com",
    "shotgun.live",
    "feverup.com",
    "brownpapertickets.com",
    "tixr.com",
    "etix.com",
    "showclix.com",
    "tickettailor.com",
    "hammer.ucla.edu",
    "getty.edu",
    "lacma.org",
    "moca.org",
    "thebroad.org",
    "academymuseum.org",
    "americancinematheque.com",
    "thenewbev.com",
    "vidiotsfoundation.org",
    "braindeadstudios",
    "cap.ucla.edu",
    "laphil.org",
    "hollywoodbowl.com",
    "zebulonla.com",
    "lodgeroomhlp.com",
    "sciarc.edu",
    "huntington.org",
    "nortonsimon.org",
    "skirball.org",
    "petersen.org",
    "prs.org",
)

SUBJECT_TICKET_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\b(your tickets?|order confirmation|rsvp confirmed|you're going|you're in|ticket confirmation|e-?ticket|admission confirmation|pass for|spot is saved)\b", re.I),
    re.compile(r"\b(tickets? for|confirmation for|see you at|reminder:|doors open)\b", re.I),
)

# Noise filter — skip pure marketing newsletters or shipping/retail orders
NOISE_SUBJECT_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\b(unsubscribe|weekly newsletter|on sale soon|presale code|just announced|password reset|verify your email|shipping confirmation|your package|uber eats|doordash|flight confirmation|boarding pass)\b", re.I),
)

# Known LA venue patterns for clean canonical venue extraction from email bodies
KNOWN_LA_VENUES: tuple[tuple[str, str, str], ...] = (
    # (regex pattern, canonical venue name, default event_category enum)
    (r"\bhammer museum\b", "Hammer Museum", "visual_art"),
    (r"\bgetty center\b", "Getty Center", "visual_art"),
    (r"\bgetty villa\b", "Getty Villa", "visual_art"),
    (r"\blacma\b|los angeles county museum of art", "LACMA", "visual_art"),
    (r"\bmoca\b|geffen contemporary", "MOCA", "visual_art"),
    (r"\bthe broad\b", "The Broad", "visual_art"),
    (r"\bacademy museum\b", "Academy Museum", "film_screening"),
    (r"\baero theat(?:re|er)\b", "Aero Theatre", "film_screening"),
    (r"\begyptian theat(?:re|er)\b", "Egyptian Theatre", "film_screening"),
    (r"\blos feliz 3\b", "Los Feliz 3", "film_screening"),
    (r"\bamerican cinematheque\b", "American Cinematheque", "film_screening"),
    (r"\bnew beverly\b", "New Beverly Cinema", "film_screening"),
    (r"\bvidiots\b", "Vidiots", "film_screening"),
    (r"\bbrain dead studios\b", "Brain Dead Studios", "film_screening"),
    (r"\bbilly wilder\b", "Billy Wilder Theater", "film_screening"),
    (r"\broyce hall\b", "Royce Hall", "music_performance"),
    (r"\bnimoy theat(?:re|er)\b", "Nimoy Theater", "music_performance"),
    (r"\bschoenberg hall\b", "Schoenberg Hall", "music_performance"),
    (r"\bfowler museum\b", "Fowler Museum", "visual_art"),
    (r"\bsci-?arc\b", "SCI-Arc", "talks_lectures"),
    (r"\bbergamot station\b", "Bergamot Station", "visual_art"),
    (r"\bzebulon\b", "Zebulon", "music_performance"),
    (r"\blodge room\b", "Lodge Room", "music_performance"),
    (r"\bteragram ballroom\b", "Teragram Ballroom", "music_performance"),
    (r"\bthe echo\b|\bechoplex\b", "The Echo / Echoplex", "music_performance"),
    (r"\bthe roxy\b", "The Roxy", "music_performance"),
    (r"\btroubadour\b", "Troubadour", "music_performance"),
    (r"\bfonda theat(?:re|er)\b", "Fonda Theatre", "music_performance"),
    (r"\bshrine auditorium\b|\bshrine expo\b", "Shrine Auditorium", "music_performance"),
    (r"\bwalt disney concert hall\b", "Walt Disney Concert Hall", "music_performance"),
    (r"\bhollywood bowl\b", "Hollywood Bowl", "music_performance"),
    (r"\bgreek theat(?:re|er)\b", "Greek Theatre", "music_performance"),
    (r"\bford theat(?:re|er)\b|\bthe ford\b", "Ford Theatre", "music_performance"),
    (r"\bphilosophical research society\b", "Philosophical Research Society", "talks_lectures"),
    (r"\bthe huntington\b", "The Huntington", "visual_art"),
    (r"\bnorton simon\b", "Norton Simon Museum", "visual_art"),
    (r"\bskirball\b", "Skirball Cultural Center", "visual_art"),
    (r"\bpetersen automotive\b", "Petersen Automotive Museum", "visual_art"),
    (r"\bgriffith observatory\b", "Griffith Observatory", "festival_outdoor"),
    (r"\btopanga\b", "Topanga Community Center", "festival_outdoor"),
    (r"\bhollywood forever\b", "Hollywood Forever", "film_screening"),
    (r"\bthe wiltern\b", "The Wiltern", "music_performance"),
    (r"\bthe palladium\b|hollywood palladium", "Hollywood Palladium", "music_performance"),
    (r"\bthe belasco\b", "The Belasco", "music_performance"),
    (r"\b1720\b", "1720 Warehouse", "music_performance"),
    (r"\binto the woods\b", "Into The Woods LA", "music_performance"),
    (r"\bmidnight lovers\b", "Midnight Lovers", "music_performance"),
    (r"\bsound nightclub\b", "Sound Nightclub", "music_performance"),
    (r"\bgin ling way\b", "Gin Ling Way", "music_performance"),
    (r"\breframe studios\b", "Reframe Studios", "music_performance"),
    (r"\beast end studios\b", "East End Studios", "music_performance"),
    (r"\bjungle hollywood\b", "Jungle Hollywood", "music_performance"),
    (r"\bcabrillo beach\b", "Cabrillo Beach", "music_performance"),
    (r"\bspotlight\b", "Spotlight", "music_performance"),
    (r"\bin sheep's clothing\b", "In Sheep's Clothing", "music_performance"),
    (r"\bsam first\b", "Sam First", "music_performance"),
    (r"\bgold-?diggers\b", "Gold-Diggers", "music_performance"),
)


def _decode_mime_header(value: str | None) -> str:
    if not value:
        return ""
    parts = []
    for chunk, charset in decode_header(value):
        if isinstance(chunk, bytes):
            parts.append(chunk.decode(charset or "utf-8", errors="replace"))
        else:
            parts.append(chunk)
    return " ".join(parts).strip()


def _extract_plain_body(msg: Message) -> str:
    texts: list[str] = []
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            disp = str(part.get("Content-Disposition") or "")
            if "attachment" in disp.lower():
                continue
            if ctype in ("text/plain", "text/html"):
                payload = part.get_payload(decode=True)
                if payload:
                    charset = part.get_content_charset() or "utf-8"
                    raw = payload.decode(charset, errors="replace")
                    if ctype == "text/html":
                        raw = re.sub(r"<style[^>]*>.*?</style>", " ", raw, flags=re.S | re.I)
                        raw = re.sub(r"<script[^>]*>.*?</script>", " ", raw, flags=re.S | re.I)
                        raw = re.sub(r"<[^>]+>", " ", raw)
                    texts.append(raw)
    else:
        payload = msg.get_payload(decode=True)
        if payload:
            charset = msg.get_content_charset() or "utf-8"
            raw = payload.decode(charset, errors="replace")
            if msg.get_content_type() == "text/html":
                raw = re.sub(r"<[^>]+>", " ", raw)
            texts.append(raw)
    merged = re.sub(r"\s+", " ", " ".join(texts)).strip()
    return merged[:6000]


def _is_event_email(sender: str, subject: str, body: str) -> bool:
    sender_low = sender.lower()
    if any(p.search(subject) for p in NOISE_SUBJECT_PATTERNS):
        return False

    from_known_sender = any(domain in sender_low for domain in EVENT_SENDER_DOMAINS)
    matches_ticket_subject = any(p.search(subject) for p in SUBJECT_TICKET_PATTERNS)

    if from_known_sender and (
        matches_ticket_subject
        or re.search(r"\b(order #|ticket|admit|rsvp|qr code|doors|general admission|seat|row)\b", body, re.I)
    ):
        return True

    if matches_ticket_subject and re.search(
        r"\b(doors|venue|admit|ticket|rsvp|screening|concert|exhibition|museum|theater|theatre|dj|live)\b",
        f"{subject} {body[:1200]}",
        re.I,
    ):
        return True

    return False


def _clean_event_title(subject: str) -> str:
    title = subject.strip()
    # Strip common receipt prefixes
    prefixes = (
        r"^(?:re:|fwd?:)\s*",
        r"^(?:your\s+)?tickets?\s+(?:for|to)\s*:?\s*",
        r"^order\s+confirmation(?:\s+for|\s*[-:–—])?\s*",
        r"^rsvp\s+confirmed(?:\s+for|\s*[-:–—])?\s*",
        r"^you(?:'|’)re\s+(?:going|in)(?:\s+to|\s*[-:!–—])?\s*",
        r"^confirmation(?:\s+for|\s*[-:–—])?\s*",
        r"^reminder(?:\s*[-:–—])?\s*",
        r"^see\s+you\s+at\s+",
    )
    for pat in prefixes:
        title = re.sub(pat, "", title, flags=re.I).strip()
    # Strip trailing order numbers like "(Order #12345)"
    title = re.sub(r"\s*[\(\[]?order\s*#?\s*[a-z0-9-]+[\)\]]?\s*$", "", title, flags=re.I).strip()
    title = re.sub(r"\s*[-|–—]\s*(eventbrite|dice|resident advisor|ticketmaster|axs|partiful|luma)\s*$", "", title, flags=re.I).strip()
    return title[:160]


def _infer_venue_and_category(sender: str, subject: str, body: str) -> tuple[str, str]:
    blob = f"{subject} {body[:2000]} {sender}"
    for pattern, canonical_venue, default_cat in KNOWN_LA_VENUES:
        if re.search(pattern, blob, re.I):
            return canonical_venue, default_cat

    # Look for explicit "Venue:" or "Location:" or "at <Venue>" cues
    venue = ""
    m = re.search(r"(?:venue|location|where)\s*:\s*([A-Za-z0-9 '&.,-]{3,60})", body, re.I)
    if m:
        venue = m.group(1).strip(" .,-")
    else:
        m2 = re.search(r"\bat\s+([A-Z][A-Za-z0-9 '&.-]{2,45})", subject)
        if m2:
            venue = m2.group(1).strip(" .,-")

    # Infer category from text cues (aligned to schema.sql event_category enum)
    low = blob.lower()
    if any(w in low for w in ("35mm", "70mm", "screening", "cinema", "film", "movie")):
        category = "film_screening"
    elif any(w in low for w in ("dj", "warehouse", "afterhours", "ra.co", "resident advisor", "club", "rave", "techno", "house", "concert", "live", "band", "tour", "jazz", "symphony", "philharmonic", "dice.fm", "quartet", "vinyl")):
        category = "music_performance"
    elif any(w in low for w in ("museum", "gallery", "exhibition", "opening reception", "art")):
        category = "visual_art"
    elif any(w in low for w in ("lecture", "talk", "symposium", "conversation", "panel", "architecture", "design", "author")):
        category = "talks_lectures"
    elif any(w in low for w in ("surf", "hike", "trail", "park", "observatory", "garden", "festival")):
        category = "festival_outdoor"
    else:
        category = "music_performance"

    return venue, category


def _extract_date_iso(date_header: str | None, body: str) -> str:
    if date_header:
        try:
            dt = parsedate_to_datetime(date_header)
            return dt.date().isoformat()
        except Exception:
            pass
    # Fallback ISO match
    m = re.search(r"\b(20\d{2}-\d{2}-\d{2})\b", body)
    if m:
        return m.group(1)
    return ""


def parse_email_dict(item: dict[str, Any]) -> dict[str, Any] | None:
    """Parse a normalized email dict `{from, subject, date, body}` into an attended event record."""
    sender = str(item.get("from") or item.get("sender") or "")
    subject = str(item.get("subject") or "")
    body = str(item.get("body") or item.get("snippet") or "")
    date_raw = str(item.get("date") or "")

    if not _is_event_email(sender, subject, body):
        return None

    title = _clean_event_title(subject)
    if not title or len(title) < 3:
        return None

    venue, category = _infer_venue_and_category(sender, subject, body)
    date_iso = _extract_date_iso(date_raw, body)

    blob = f"{title} {venue} {body[:1200]}"
    clusters = detect_clusters(blob)
    keywords: list[str] = list(clusters)

    # Pull out notable format/genre keywords present in the receipt
    for kw in (
        "35mm", "70mm", "16mm", "vinyl", "ambient", "techno", "house", "dub",
        "jazz", "modular", "architecture", "photography", "ceramics", "surf",
        "opening reception", "q&a", "director in person", "orchestra", "acoustic",
        "experimental", "disco", "post-punk", "folk", "design",
    ):
        if kw in blob.lower() and kw not in keywords:
            keywords.append(kw)

    return {
        "title": title,
        "venue": venue,
        "date": date_iso,
        "category": category,
        "sender": sender[:120],
        "keywords": keywords[:10],
    }


def extract_from_message(msg: Message) -> dict[str, Any] | None:
    return parse_email_dict(
        {
            "from": _decode_mime_header(msg.get("From")),
            "subject": _decode_mime_header(msg.get("Subject")),
            "date": msg.get("Date") or "",
            "body": _extract_plain_body(msg),
        }
    )


def scan_mbox(mbox_path: str | Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    mb = mailbox.mbox(str(mbox_path))
    for msg in mb:
        rec = extract_from_message(msg)
        if rec:
            records.append(rec)
    return records


def scan_eml_dir(eml_dir: str | Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for path in sorted(Path(eml_dir).rglob("*.eml")):
        raw = path.read_bytes()
        msg = email.message_from_bytes(raw)
        rec = extract_from_message(msg)
        if rec:
            records.append(rec)
    return records


def scan_json_emails(json_path: str | Path) -> list[dict[str, Any]]:
    raw = json.loads(Path(json_path).read_text(encoding="utf-8"))
    items = raw if isinstance(raw, list) else raw.get("emails") or raw.get("messages") or []
    records: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        # Allow either raw email dicts or already-structured attended event dicts
        if "subject" in item or "from" in item or "sender" in item:
            rec = parse_email_dict(item)
            if rec:
                records.append(rec)
        elif "title" in item:
            records.append(item)
    return records


def scan_imap(
    host: str | None = None,
    user: str | None = None,
    password: str | None = None,
    mailbox_name: str = "INBOX",
    days: int = 730,
    max_messages: int = 400,
) -> list[dict[str, Any]]:
    """Scan an IMAP mailbox (e.g. Gmail via App Password) for event tickets & RSVPs."""
    host = host or os.environ.get("IMAP_HOST", "imap.gmail.com")
    user = user or os.environ.get("IMAP_USER")
    password = password or os.environ.get("IMAP_PASS")
    if not (user and password):
        raise ValueError(
            "IMAP_USER and IMAP_PASS must be set (for Gmail, create a Google App Password)."
        )

    since_date = (datetime.now() - timedelta(days=days)).strftime("%d-%b-%Y")
    records: list[dict[str, Any]] = []
    seen_uids: set[bytes] = set()

    with imaplib.IMAP4_SSL(host) as conn:
        conn.login(user, password)
        conn.select(mailbox_name, readonly=True)

        search_terms = [
            f'(SINCE "{since_date}" SUBJECT "ticket")',
            f'(SINCE "{since_date}" SUBJECT "RSVP")',
            f'(SINCE "{since_date}" SUBJECT "Order Confirmation")',
            f'(SINCE "{since_date}" FROM "dice.fm")',
            f'(SINCE "{since_date}" FROM "ra.co")',
            f'(SINCE "{since_date}" FROM "eventbrite.com")',
            f'(SINCE "{since_date}" FROM "partiful.com")',
            f'(SINCE "{since_date}" FROM "lu.ma")',
            f'(SINCE "{since_date}" FROM "americancinematheque")',
            f'(SINCE "{since_date}" FROM "hammer.ucla.edu")',
            f'(SINCE "{since_date}" FROM "getty.edu")',
            f'(SINCE "{since_date}" FROM "lacma.org")',
        ]
        for query in search_terms:
            typ, data = conn.search(None, query)
            if typ != "OK" or not data or not data[0]:
                continue
            for num in data[0].split():
                seen_uids.add(num)
                if len(seen_uids) >= max_messages:
                    break
            if len(seen_uids) >= max_messages:
                break

        for num in sorted(seen_uids, key=int, reverse=True)[:max_messages]:
            typ, msg_data = conn.fetch(num, "(RFC822)")
            if typ != "OK" or not msg_data or not isinstance(msg_data[0], tuple):
                continue
            msg = email.message_from_bytes(msg_data[0][1])
            rec = extract_from_message(msg)
            if rec:
                records.append(rec)

    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="Calibrate chriscal taste profile from event emails.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--mbox", help="Path to a .mbox email archive (e.g. Google Takeout)")
    group.add_argument("--eml-dir", help="Path to a folder containing .eml files")
    group.add_argument("--json", help="Path to a JSON list of email objects or attended events")
    group.add_argument("--imap", action="store_true", help="Scan IMAP mailbox using IMAP_HOST/IMAP_USER/IMAP_PASS")
    parser.add_argument("--mailbox", default="INBOX", help="IMAP mailbox name (default: INBOX, or '[Gmail]/All Mail')")
    parser.add_argument("--days", type=int, default=730, help="Lookback window in days for --imap (default: 730)")
    parser.add_argument("--profile", help="Override taste_profile.json path")
    parser.add_argument("--dry-run", action="store_true", help="Parse and print summary without saving")
    args = parser.parse_args()

    if args.mbox:
        records = scan_mbox(args.mbox)
        source_label = "mbox"
    elif args.eml_dir:
        records = scan_eml_dir(args.eml_dir)
        source_label = "eml"
    elif args.json:
        records = scan_json_emails(args.json)
        source_label = "json"
    else:
        records = scan_imap(mailbox_name=args.mailbox, days=args.days)
        source_label = "imap"

    profile = load_taste_profile(args.profile)
    summary = ingest_attended_events(
        records,
        profile=profile,
        source_label=source_label,
        save=not args.dry_run,
        path=args.profile,
    )
    print(json.dumps({"extracted_count": len(records), "dry_run": args.dry_run, "profile_summary": summary}, indent=2))


if __name__ == "__main__":
    main()
