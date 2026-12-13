"""
chriscal Monday morning weekly email digest.

Assembles a taste-calibrated, editorial Monday morning email broadsheet:
  1. Surf & Tide Window (Wavecast outlook + week tide highlights)
  2. Weekday Picks (Mon-Thu core taste hits)
  3. Weekend Marquee (Fri-Sun core taste hits)
  4. Stretch Your Range (2-3 high-signal picks outside habitual venues/genres)
  5. On the Horizon (Days 8-14 early ticket radar)

Delivery supports:
  - Resend HTTPS API (`RESEND_API_KEY`) — recommended on VPS (no SMTP port issues)
  - SMTP TLS/SSL (`SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASS`) — e.g. Gmail App Password

CLI usage:
  python weekly_digest.py --preview /tmp/chriscal_digest.html
  python weekly_digest.py --send
"""

from __future__ import annotations

import argparse
import asyncio
import html
import logging
import os
import smtplib
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from email.message import EmailMessage
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

if TYPE_CHECKING:
    import asyncpg

from taste_profile import (
    TasteScore,
    load_taste_profile,
    select_curated_slate,
    summarize_taste_profile,
)

logger = logging.getLogger("chriscal.weekly_digest")

LA_TZ = ZoneInfo("America/Los_Angeles")
SITE_URL = os.environ.get("CHRISCAL_SITE_URL", "https://calendar.christophernagel.com").rstrip("/")


@dataclass(frozen=True)
class RenderedDigest:
    week_start: date
    week_end: date
    subject: str
    html_body: str
    text_body: str
    core_count: int
    stretch_count: int
    horizon_count: int


def _ev_val(ev: Any, key: str, default: Any = None) -> Any:
    if isinstance(ev, dict):
        return ev.get(key, default)
    try:
        return ev[key]
    except (KeyError, IndexError, TypeError):
        return getattr(ev, key, default)


def _parse_start_la(ev: Any) -> datetime | None:
    raw = _ev_val(ev, "start_at")
    if isinstance(raw, str):
        try:
            raw = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return None
    if isinstance(raw, datetime):
        if raw.tzinfo is None:
            return raw.replace(tzinfo=LA_TZ)
        return raw.astimezone(LA_TZ)
    return None


def _fmt_event_when(dt: datetime | None) -> str:
    if not dt:
        return "Time TBD"
    return f"{dt.strftime('%a, %b %-d')} · {dt.strftime('%I:%M %p').lstrip('0')}"


def _clean_excerpt(text: str | None, max_len: int = 165) -> str:
    if not text:
        return ""
    compact = " ".join(str(text).split())
    if len(compact) <= max_len:
        return compact
    return compact[: max_len - 1].rsplit(" ", 1)[0] + "…"


def build_weekly_digest(
    events_14d: list[Any],
    *,
    week_start: date | None = None,
    surf_report_text: str | None = None,
    forecast_text: str | None = None,
    tide_summary: str | None = None,
    profile: dict[str, Any] | None = None,
) -> RenderedDigest:
    """Build both HTML and plain-text Monday Morning digest from raw events & surf data."""
    if profile is None:
        profile = load_taste_profile()

    if week_start is None:
        today_la = datetime.now(LA_TZ).date()
        week_start = today_la

    week_end = week_start + timedelta(days=6)
    horizon_end = week_start + timedelta(days=13)

    # Split into This Week (days 0..6) and On the Horizon (days 7..13)
    this_week_events: list[Any] = []
    horizon_events: list[Any] = []
    for ev in events_14d:
        dt = _parse_start_la(ev)
        if not dt:
            continue
        ev_date = dt.date()
        if week_start <= ev_date <= week_end:
            this_week_events.append(ev)
        elif week_end < ev_date <= horizon_end:
            horizon_events.append(ev)

    core_this_week, stretch_this_week = select_curated_slate(
        this_week_events, profile=profile, limit=13, max_per_venue=2
    )
    horizon_core, _ = select_curated_slate(
        horizon_events, profile=profile, limit=4, max_per_venue=1
    )

    # Split core into Weekday (Mon–Thu) and Weekend (Fri–Sun)
    weekday_picks: list[tuple[Any, TasteScore]] = []
    weekend_picks: list[tuple[Any, TasteScore]] = []
    for ev, ts in core_this_week:
        dt = _parse_start_la(ev)
        if dt and dt.weekday() >= 4:  # Fri(4), Sat(5), Sun(6)
            weekend_picks.append((ev, ts))
        else:
            weekday_picks.append((ev, ts))

    # Chronological order within each bucket
    weekday_picks.sort(key=lambda item: _parse_start_la(item[0]) or datetime.max.replace(tzinfo=LA_TZ))
    weekend_picks.sort(key=lambda item: _parse_start_la(item[0]) or datetime.max.replace(tzinfo=LA_TZ))
    stretch_this_week.sort(key=lambda item: _parse_start_la(item[0]) or datetime.max.replace(tzinfo=LA_TZ))
    horizon_core.sort(key=lambda item: _parse_start_la(item[0]) or datetime.max.replace(tzinfo=LA_TZ))

    summary = summarize_taste_profile(profile)
    date_range_label = f"{week_start.strftime('%b %-d')} – {week_end.strftime('%b %-d, %Y')}"
    subject = f"chriscal · Week of {week_start.strftime('%b %-d')} — Surf, Core Picks & Stretch Range"

    surf_snippet = ""
    if surf_report_text:
        surf_snippet = _clean_excerpt(surf_report_text.replace("**", ""), 420)
    elif forecast_text:
        surf_snippet = _clean_excerpt(forecast_text, 340)
    else:
        surf_snippet = "Latest Wavecast swell briefing is syncing — check chriscal for live Santa Monica tide windows."

    # ---- Plain-text edition ----
    text_lines = [
        f"CHRISCAL · MONDAY EDITION ({date_range_label})",
        "=" * 56,
        "",
        "SURF & TIDE WINDOW",
        surf_snippet,
    ]
    if tide_summary:
        text_lines.append(f"Tides today: {tide_summary}")
    text_lines.append("")

    def _append_text_section(heading: str, items: list[tuple[Any, TasteScore]]) -> None:
        text_lines.append(heading)
        text_lines.append("-" * len(heading))
        if not items:
            text_lines.append("No picks scheduled in this window yet.")
            text_lines.append("")
            return
        for ev, ts in items:
            dt = _parse_start_la(ev)
            title = str(_ev_val(ev, "title", "Untitled"))
            venue = str(_ev_val(ev, "venue_name") or _ev_val(ev, "venue") or "LA")
            url = str(_ev_val(ev, "ticket_url") or _ev_val(ev, "source_url") or SITE_URL)
            free_tag = " · Free" if _ev_val(ev, "is_free") else ""
            why = f" [{', '.join(ts.reasons)}]" if ts.reasons else ""
            text_lines.append(f"• {title} — {venue} ({_fmt_event_when(dt)}{free_tag}){why}")
            text_lines.append(f"  {url}")
        text_lines.append("")

    _append_text_section("MON–THU PICKS", weekday_picks)
    _append_text_section("WEEKEND MARQUEE (FRI–SUN)", weekend_picks)
    _append_text_section("STRETCH YOUR RANGE (DISCOVERY PICKS)", stretch_this_week)
    if horizon_core:
        _append_text_section("ON THE HORIZON (NEXT WEEK)", horizon_core)

    text_lines.extend(
        [
            f"Full calendar: {SITE_URL}",
            f"Subscribe (.ics): {SITE_URL}/feed.ics",
        ]
    )
    text_body = "\n".join(text_lines)

    # ---- HTML edition ----
    def _render_card(ev: Any, ts: TasteScore, is_stretch_card: bool = False) -> str:
        dt = _parse_start_la(ev)
        title = html.escape(str(_ev_val(ev, "title", "Untitled")))
        venue = html.escape(str(_ev_val(ev, "venue_name") or _ev_val(ev, "venue") or "Los Angeles"))
        when = html.escape(_fmt_event_when(dt))
        url = html.escape(str(_ev_val(ev, "ticket_url") or _ev_val(ev, "source_url") or SITE_URL))
        desc = html.escape(_clean_excerpt(_ev_val(ev, "description"), 145))
        cat = html.escape(str(_ev_val(ev, "category", "event")).replace("_", " ").title())
        free_badge = (
            '<span style="display:inline-block;padding:2px 7px;border-radius:999px;font-size:11px;'
            'font-weight:600;background:#e6f4ea;color:#1b5e34;margin-left:6px;">FREE</span>'
            if _ev_val(ev, "is_free")
            else ""
        )
        reason_pills = "".join(
            f'<span style="display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;'
            f'background:{"#efe6ff" if is_stretch_card else "#f3efe8"};'
            f'color:{"#5b21b6" if is_stretch_card else "#575049"};margin-right:6px;margin-top:4px;">'
            f"{html.escape(r)}</span>"
            for r in ts.reasons[:3]
        )
        border = "#7c3aed" if is_stretch_card else "#e5dfd5"
        bg = "#faf7ff" if is_stretch_card else "#ffffff"

        desc_html = (
            f'<p style="margin:6px 0 0;font-size:13px;line-height:1.5;color:#575049;">{desc}</p>'
            if desc
            else ""
        )
        return f"""
        <div style="border:1px solid {border};background:{bg};border-radius:10px;padding:14px 16px;margin-bottom:10px;">
          <div style="font-size:11px;letter-spacing:0.06em;text-transform:uppercase;color:#78716c;margin-bottom:4px;">
            {when} &nbsp;·&nbsp; {cat}{free_badge}
          </div>
          <a href="{url}" style="font-size:16px;font-weight:700;color:#1c1917;text-decoration:none;line-height:1.3;">
            {title}
          </a>
          <div style="font-size:13px;font-weight:600;color:#44403c;margin-top:3px;">{venue}</div>
          {desc_html}
          <div style="margin-top:6px;">{reason_pills}</div>
        </div>
        """

    def _render_section(heading: str, subtitle: str, items: list[tuple[Any, TasteScore]], stretch: bool = False) -> str:
        if not items:
            cards = '<p style="font-size:13px;color:#78716c;margin:0 0 12px;">Nothing high-signal in this slot yet — check the live calendar for late additions.</p>'
        else:
            cards = "\n".join(_render_card(ev, ts, is_stretch_card=stretch) for ev, ts in items)
        return f"""
        <div style="margin-top:26px;">
          <h2 style="margin:0 0 2px;font-size:13px;letter-spacing:0.12em;text-transform:uppercase;color:{'#6d28d9' if stretch else '#1c1917'};">
            {html.escape(heading)}
          </h2>
          <p style="margin:0 0 12px;font-size:12px;color:#78716c;">{html.escape(subtitle)}</p>
          {cards}
        </div>
        """

    cal_badge = (
        f"Calibrated from {summary['attended_count']} attended events · {int(summary['stretch_ratio']*100)}% stretch range"
        if summary["attended_count"] > 0
        else f"LA baseline taste profile · {int(summary['stretch_ratio']*100)}% stretch range"
    )
    tide_html = (
        f'<div style="margin-top:8px;font-size:12px;color:#0f4c5c;font-weight:600;">Today\'s tides: {html.escape(tide_summary)}</div>'
        if tide_summary
        else ""
    )

    html_body = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>{html.escape(subject)}</title>
</head>
<body style="margin:0;padding:0;background:#f5f2ec;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1c1917;">
  <div style="max-width:640px;margin:0 auto;padding:24px 16px 40px;">
    <div style="background:#ffffff;border:1px solid #e5dfd5;border-radius:14px;padding:26px 24px;">
      <div style="border-bottom:2px solid #1c1917;padding-bottom:14px;">
        <div style="font-size:11px;letter-spacing:0.16em;text-transform:uppercase;color:#78716c;">
          CHRISCAL &nbsp;·&nbsp; MONDAY MORNING EDITION
        </div>
        <h1 style="margin:6px 0 4px;font-size:24px;line-height:1.2;color:#1c1917;">
          Week of {html.escape(date_range_label)}
        </h1>
        <div style="font-size:12px;color:#575049;">{html.escape(cal_badge)}</div>
      </div>

      <div style="margin-top:18px;background:#eef6f8;border:1px solid #cce3ea;border-radius:10px;padding:14px 16px;">
        <div style="font-size:11px;letter-spacing:0.12em;text-transform:uppercase;color:#0f4c5c;font-weight:700;margin-bottom:6px;">
          Surf &amp; Tide Window
        </div>
        <p style="margin:0;font-size:13.5px;line-height:1.55;color:#1f3b44;">
          {html.escape(surf_snippet)}
        </p>
        {tide_html}
      </div>

      {_render_section("Mon–Thu Picks", "High-signal evenings and exhibitions across LA", weekday_picks)}
      {_render_section("Weekend Marquee", "Friday through Sunday core hits", weekend_picks)}
      {_render_section("Stretch Your Range", "Curated picks from rooms and disciplines outside your recent loop", stretch_this_week, stretch=True)}
      {_render_section("On the Horizon", "Next week early-ticket radar (days 8–14)", horizon_core) if horizon_core else ""}

      <div style="margin-top:28px;padding-top:16px;border-top:1px solid #e5dfd5;font-size:12px;color:#78716c;display:flex;justify-content:space-between;flex-wrap:wrap;gap:8px;">
        <a href="{html.escape(SITE_URL)}" style="color:#1c1917;font-weight:600;text-decoration:none;">Open chriscal &rarr;</a>
        <a href="{html.escape(SITE_URL)}/feed.ics" style="color:#575049;text-decoration:none;">Subscribe (.ics)</a>
        <a href="{html.escape(SITE_URL)}/api/digest/preview" style="color:#575049;text-decoration:none;">Web preview</a>
      </div>
    </div>
  </div>
</body>
</html>"""

    return RenderedDigest(
        week_start=week_start,
        week_end=week_end,
        subject=subject,
        html_body=html_body,
        text_body=text_body,
        core_count=len(weekday_picks) + len(weekend_picks),
        stretch_count=len(stretch_this_week),
        horizon_count=len(horizon_core),
    )


async def render_weekly_digest_from_db(
    pool: asyncpg.Pool,
    week_start: date | None = None,
) -> RenderedDigest:
    """Query Postgres for 14-day events, surf report, and tides, then render the digest."""
    from report_generator import (
        _fetch_events_next_14_days,
        _fetch_todays_tides,
        _fetch_wavecast_forecast,
        _format_tide_summary,
        _get_report_by_type,
        _get_sunset_str,
    )

    today = week_start or datetime.now(LA_TZ).date()
    events = await _fetch_events_next_14_days(pool, today)
    surf_row = await _get_report_by_type(pool, today, "surf")
    forecast_text, _ = await _fetch_wavecast_forecast(pool)
    tide_rows = await _fetch_todays_tides(pool, today)
    tide_summary = _format_tide_summary(tide_rows, _get_sunset_str(today))

    return build_weekly_digest(
        events,
        week_start=today,
        surf_report_text=surf_row["report_text"] if surf_row else None,
        forecast_text=forecast_text,
        tide_summary=tide_summary,
        profile=load_taste_profile(),
    )


async def send_email_digest(
    digest: RenderedDigest,
    to_email: str | None = None,
    from_email: str | None = None,
) -> dict[str, Any]:
    """Send the rendered digest via Resend API (preferred) or SMTP."""
    recipient = to_email or os.environ.get("DIGEST_EMAIL_TO")
    sender = from_email or os.environ.get("DIGEST_EMAIL_FROM") or os.environ.get("SMTP_USER")
    if not recipient:
        return {"sent": False, "transport": "none", "reason": "DIGEST_EMAIL_TO is not configured"}

    resend_key = os.environ.get("RESEND_API_KEY")
    if resend_key:
        import httpx
        from_header = sender or "chriscal <digest@christophernagel.com>"
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                "https://api.resend.com/emails",
                headers={
                    "Authorization": f"Bearer {resend_key}",
                    "Content-Type": "application/json",
                },
                json={
                    "from": from_header,
                    "to": [addr.strip() for addr in recipient.split(",") if addr.strip()],
                    "subject": digest.subject,
                    "html": digest.html_body,
                    "text": digest.text_body,
                },
            )
            resp.raise_for_status()
            payload = resp.json()
        logger.info(f"Weekly digest sent via Resend to {recipient} (id={payload.get('id')})")
        return {"sent": True, "transport": "resend", "to": recipient, "id": payload.get("id")}

    smtp_host = os.environ.get("SMTP_HOST")
    smtp_user = os.environ.get("SMTP_USER")
    smtp_pass = os.environ.get("SMTP_PASS")
    smtp_port = int(os.environ.get("SMTP_PORT", "587"))
    if smtp_host and smtp_user and smtp_pass:
        msg = EmailMessage()
        msg["Subject"] = digest.subject
        msg["From"] = sender or smtp_user
        msg["To"] = recipient
        msg.set_content(digest.text_body)
        msg.add_alternative(digest.html_body, subtype="html")

        def _smtp_send() -> None:
            if smtp_port == 465:
                with smtplib.SMTP_SSL(smtp_host, smtp_port, timeout=20) as server:
                    server.login(smtp_user, smtp_pass)
                    server.send_message(msg)
            else:
                with smtplib.SMTP(smtp_host, smtp_port, timeout=20) as server:
                    server.ehlo()
                    server.starttls()
                    server.login(smtp_user, smtp_pass)
                    server.send_message(msg)

        await asyncio.to_thread(_smtp_send)
        logger.info(f"Weekly digest sent via SMTP ({smtp_host}) to {recipient}")
        return {"sent": True, "transport": "smtp", "to": recipient}

    return {
        "sent": False,
        "transport": "none",
        "reason": "Configure RESEND_API_KEY or SMTP_HOST/SMTP_USER/SMTP_PASS to enable email delivery",
    }


async def generate_and_send_weekly_digest(
    pool: asyncpg.Pool,
    *,
    dry_run: bool = False,
    to_email: str | None = None,
) -> dict[str, Any]:
    """Generate the Monday morning weekly digest, optionally email it, and log it in daily_reports."""
    from report_generator import _write_report

    today = datetime.now(LA_TZ).date()
    digest = await render_weekly_digest_from_db(pool, week_start=today)

    delivery: dict[str, Any]
    if dry_run:
        delivery = {"sent": False, "transport": "dry_run", "reason": "dry_run=True"}
    else:
        delivery = await send_email_digest(digest, to_email=to_email)

    # Record in daily_reports so Monday startup catch-up never double-sends
    if delivery.get("sent") or dry_run:
        try:
            await _write_report(
                pool,
                today,
                "weekly_digest",
                digest.text_body,
                f"digest:{delivery.get('transport', 'unknown')}",
                0,
                0,
            )
        except Exception as e:
            logger.error(f"Failed to log weekly_digest in daily_reports: {e}", exc_info=True)

    return {
        "week_start": str(digest.week_start),
        "week_end": str(digest.week_end),
        "subject": digest.subject,
        "core_count": digest.core_count,
        "stretch_count": digest.stretch_count,
        "horizon_count": digest.horizon_count,
        "delivery": delivery,
    }


async def _cli_main() -> None:
    parser = argparse.ArgumentParser(description="Preview or send chriscal Monday morning digest.")
    parser.add_argument("--preview", help="Write rendered HTML digest to this file path")
    parser.add_argument("--send", action="store_true", help="Send the digest using configured email transport")
    parser.add_argument("--to", help="Override recipient email address")
    args = parser.parse_args()

    import asyncpg

    db_url = os.environ.get("DATABASE_URL", "postgresql://localhost/chriscal")
    pool = await asyncpg.create_pool(db_url, min_size=1, max_size=3)
    try:
        digest = await render_weekly_digest_from_db(pool)
        if args.preview:
            out = Path(args.preview)
            out.write_text(digest.html_body, encoding="utf-8")
            print(f"Wrote digest preview ({digest.core_count} core, {digest.stretch_count} stretch) to {out}")
        if args.send:
            res = await send_email_digest(digest, to_email=args.to)
            print(res)
        if not args.preview and not args.send:
            print(digest.text_body)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(_cli_main())
