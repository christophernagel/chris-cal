"""
chriscal living taste profile & range-expansion scoring engine.

Learns from Chris's attended events (imported from email receipts, RSVPs,
or manual pins) and balances two goals when ranking upcoming LA events:
  1. Core Hit precision — reliably surface favorite venues, formats, and artists.
  2. Taste Range Expansion ("Stretch Picks") — intentionally reserve ~25-30%
     of curated slots for high-signal venues, neighborhoods, and disciplines
     adjacent to Chris's history that he hasn't visited recently.
"""

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

LA_TZ = ZoneInfo("America/Los_Angeles")
DEFAULT_PROFILE_PATH = Path(__file__).resolve().parent / "taste_profile.json"


# Curated discipline / aesthetic keyword map used both for email attendance
# extraction and for scoring upcoming events.
KEYWORD_CLUSTERS: dict[str, tuple[str, ...]] = {
    "repertory_cinema": (
        "35mm", "70mm", "16mm", "restoration", "cinematheque", "archive",
        "director in person", "q&a", "retrospective", "film noir", "nitrate",
        "silent film", "new beverly", "aero theatre", "egyptian theatre",
        "billy wilder", "vidiots", "brain dead",
    ),
    "architecture_design": (
        "architecture", "architectural", "urbanism", "spatial", "landscape",
        "industrial design", "typography", "furniture", "brutalist", "modernist",
        "sci-arc", "aud", "case study", "craft", "ceramics", "materiality",
    ),
    "electronic_experimental": (
        "ambient", "modular", "synth", "synthesizer", "dub", "techno", "house",
        "electro", "idm", "vinyl", "sound system", "listening session", "tape",
        "experimental", "avant-garde", "drone", "krautrock", "disco", "italo",
        "balearic", "leftfield", "breaks", "jungle", "uk garage",
    ),
    "melodic_house_underground": (
        "framework", "sound nightclub", "gin ling way", "reframe studios",
        "east end studios", "innervisions", "keinemusik", "dixon", "maceo plex",
        "mano le tough", "jimi jules", "solomun", "whomadewho", "bedouin",
        "hot since 82", "daphni", "carl craig", "octave one", "royksopp",
        "röyksopp", "catz 'n dogz", "monkey safari", "warner case", "xinobi",
        "tripolism", "butch", "melodic house", "afro house", "deep house",
        "detroit techno", "open to close", "all night", "hybrid dj",
        "warehouse", "afterhours", "dj harvey", "into the woods",
        "midnight lovers", "wellness check",
    ),
    "chamber_classical_acoustic": (
        "quartet", "quintet", "beethoven", "chamber", "ehnes", "recital",
        "sonata", "philharmonic", "orchestra", "symphony", "cello", "violin",
        "strings", "piano", "ensemble", "schoenberg hall", "royce hall",
        "walt disney concert hall", "herb alpert", "jazz", "improvisation",
        "acoustic", "percussion", "folk", "post-punk", "shoegaze",
    ),
    "contemporary_art_photo": (
        "photography", "photobook", "sculpture", "installation", "painting",
        "printmaking", "monograph", "biennial", "opening reception", "curatorial",
        "light and space", "land art", "conceptual", "archive",
    ),
    "surf_coast_outdoors": (
        "surf", "ocean", "coastal", "swell", "reef", "canyon", "hike",
        "botanical", "astronomy", "stargazing", "sunset", "beach", "maritime",
    ),
    "ideas_science_tech": (
        "geospatial", "cartography", "mapping", "climate", "ecology", "optics",
        "acoustics", "computing", "ai", "robotics", "data", "symposium", "panel",
    ),
}

# High-signal LA cultural institutions & independent venues that make strong
# "stretch" recommendations when Chris hasn't attended them recently.
DISCOVERY_VENUE_CANON: set[str] = {
    "hammer museum",
    "getty center",
    "getty villa",
    "lacma",
    "moca",
    "the broad",
    "academy museum",
    "fowler museum",
    "billy wilder theater",
    "royce hall",
    "cap ucla",
    "sci-arc",
    "bergamot station",
    "griffith observatory",
    "petersen automotive museum",
    "american cinematheque",
    "aero theatre",
    "egyptian theatre",
    "new beverly cinema",
    "vidiots",
    "brain dead studios",
    "zebulon",
    "lodge room",
    "philosophical research society",
    "walt disney concert hall",
    "ford theatre",
    "hollywood bowl",
    "greek theatre",
    "norton simon museum",
    "the huntington",
    "skirball cultural center",
    "topanga community center",
    "schoenberg hall",
    "nimoy theater",
    "in sheep's clothing",
    "sam first",
    "gold-diggers",
    "spotlight",
    "sound nightclub",
    "gin ling way",
    "reframe studios",
    "east end studios",
}


def default_taste_profile() -> dict[str, Any]:
    """Return baseline taste profile prior to email calibration."""
    return {
        "version": 1,
        "updated_at": None,
        "calibration_sources": [],
        "stretch_ratio": 0.28,
        "category_weights": {
            "music_performance": 1.25,
            "film_screening": 1.22,
            "visual_art": 1.15,
            "talks_lectures": 1.15,
            "festival_outdoor": 1.18,
            "other": 0.75,
        },
        "cluster_weights": {
            "melodic_house_underground": 1.30,
            "repertory_cinema": 1.22,
            "architecture_design": 1.25,
            "electronic_experimental": 1.25,
            "chamber_classical_acoustic": 1.18,
            "contemporary_art_photo": 1.18,
            "surf_coast_outdoors": 1.20,
            "ideas_science_tech": 1.10,
        },
        "venue_weights": {},
        "keyword_weights": {
            "35mm": 0.8,
            "architecture": 0.8,
            "ambient": 0.8,
            "vinyl": 0.7,
            "modular": 0.7,
            "jazz": 0.6,
            "photography": 0.7,
            "design": 0.7,
            "opening reception": 0.6,
        },
        "zone_weights": {
            "ucla_campus": 1.05,
            "westwood_wilshire": 1.10,
            "santa_monica": 1.16,
            "topanga_malibu_canyon": 1.16,
            "west_hollywood_mid_city": 1.08,
            "silver_lake_echo_park": 1.08,
            "hollywood": 1.04,
        },
        "day_of_week_weights": {
            "Mon": 0.90,
            "Tue": 0.95,
            "Wed": 1.00,
            "Thu": 1.12,
            "Fri": 1.20,
            "Sat": 1.22,
            "Sun": 1.10,
        },
        "attended_events": [],
    }


def get_profile_path(path: str | Path | None = None) -> Path:
    if path is not None:
        return Path(path)
    env_path = os.environ.get("CHRISCAL_TASTE_PROFILE")
    if env_path:
        return Path(env_path)
    return DEFAULT_PROFILE_PATH


def load_taste_profile(path: str | Path | None = None) -> dict[str, Any]:
    """Load taste_profile.json, merging with defaults so new keys always exist."""
    profile = default_taste_profile()
    profile_path = get_profile_path(path)
    if profile_path.exists():
        try:
            raw = json.loads(profile_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for key, val in raw.items():
                    if isinstance(val, dict) and isinstance(profile.get(key), dict):
                        merged = dict(profile[key])
                        merged.update(val)
                        profile[key] = merged
                    else:
                        profile[key] = val
        except Exception:
            pass
    return profile


def save_taste_profile(profile: dict[str, Any], path: str | Path | None = None) -> Path:
    profile_path = get_profile_path(path)
    profile["updated_at"] = datetime.now(timezone.utc).isoformat()
    profile_path.parent.mkdir(parents=True, exist_ok=True)
    profile_path.write_text(json.dumps(profile, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    return profile_path


GENERIC_VENUE_STRINGS: set[str] = {
    "la",
    "los angeles",
    "tba",
    "location tba",
    "tbd",
    "la warehouse",
    "dtla warehouse",
    "la club",
    "la live club",
    "santa monica",
    "hollywood",
}

# Events that rarely match Chris's discerning cultural & underground taste
NEGATIVE_SIGNAL_TERMS: tuple[str, ...] = (
    "little sparks",
    "gingerbread",
    "storytime",
    "toddler",
    "for kids",
    "kids workshop",
    "family day",
    "family workshop",
    "2010-2015",
    "2000s throwback",
    "party rocking",
    "pop & edm",
    "pop and edm",
    "ugly sweater",
    "bar crawl",
    "pub crawl",
    "trivia night",
    "karaoke",
    "society luncheon",
    "donor luncheon",
    "member luncheon",
    "speed dating",
    "singles mixer",
)


def normalize_title_key(title: str | None) -> str:
    """Normalize event titles to collapse cross-source duplicates (e.g. RA + DICE, Hammer + Wilder)."""
    if not title:
        return ""
    base = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", title.lower())
    base = re.sub(r"[^a-z0-9\s]", " ", base)
    tokens = [t for t in base.split() if t not in {"the", "a", "an", "in", "l", "la", "los", "angeles", "presents", "live"}]
    return " ".join(tokens[:6])
def normalize_venue(name: str | None) -> str:
    if not name:
        return ""
    cleaned = re.sub(r"[^a-z0-9\s&-]", " ", name.lower())
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def detect_clusters(text: str) -> list[str]:
    lower = text.lower()
    matched = []
    for cluster, terms in KEYWORD_CLUSTERS.items():
        if any(term in lower for term in terms):
            matched.append(cluster)
    return matched


@dataclass(frozen=True)
class TasteScore:
    score: float
    core_score: float
    stretch_score: float
    tier: str  # "core_hit" | "stretch_pick" | "solid" | "background"
    is_stretch: bool
    reasons: list[str] = field(default_factory=list)
    matched_clusters: list[str] = field(default_factory=list)


def _event_field(event: Any, key: str, default: Any = None) -> Any:
    if isinstance(event, dict):
        return event.get(key, default)
    try:
        return event[key]
    except (KeyError, IndexError, TypeError):
        return getattr(event, key, default)


def score_event_taste(event: Any, profile: dict[str, Any] | None = None) -> TasteScore:
    """Compute both core-affinity score and stretch/discovery score for an event."""
    if profile is None:
        profile = load_taste_profile()

    title = str(_event_field(event, "title", "") or "")
    description = str(_event_field(event, "description", "") or "")
    venue_raw = str(_event_field(event, "venue_name", "") or _event_field(event, "venue", "") or "")
    venue_norm = normalize_venue(venue_raw)
    category = str(_event_field(event, "category", "other") or "other")
    zone = str(_event_field(event, "zone", "") or "")
    tags = _event_field(event, "tags", []) or []
    auto_priority = int(_event_field(event, "auto_priority", 1) or 1)
    is_pinned = bool(_event_field(event, "is_pinned", False))
    is_free = bool(_event_field(event, "is_free", False))
    start_at = _event_field(event, "start_at")

    blob = " ".join([title, description, venue_raw, " ".join(str(t) for t in tags)]).lower()
    matched_clusters = detect_clusters(blob)

    # 1. Base editorial signal from DB auto_priority (1..3)
    core = auto_priority * 1.4
    reasons: list[str] = []

    if is_pinned:
        core += 3.0
        reasons.append("Pinned")

    # 2. Category affinity
    cat_w = float(profile.get("category_weights", {}).get(category, 1.0))
    core *= cat_w
    if cat_w >= 1.25:
        reasons.append(category.replace("_", " ").title())

    # 3. Attended venue familiarity vs. unexplored canon discovery
    venue_weights: dict[str, float] = profile.get("venue_weights", {})
    attended_venue_hit = 0.0
    is_specific_venue = len(venue_norm) >= 5 and venue_norm not in GENERIC_VENUE_STRINGS
    if is_specific_venue:
        for known_v, w in venue_weights.items():
            if not known_v or known_v in GENERIC_VENUE_STRINGS or len(known_v) < 5:
                continue
            if known_v == venue_norm or known_v in venue_norm or venue_norm in known_v:
                attended_venue_hit = max(attended_venue_hit, float(w))

    if attended_venue_hit > 0:
        core += min(2.4, attended_venue_hit * 1.1)
        reasons.append("Proven Venue")

    has_negative_signal = any(term in blob for term in NEGATIVE_SIGNAL_TERMS)

    # 4. Cluster & keyword affinity
    cluster_weights: dict[str, float] = profile.get("cluster_weights", {})
    cluster_boost = 0.0
    for c in matched_clusters:
        w = float(cluster_weights.get(c, 1.0))
        if w > 1.0:
            cluster_boost += (w - 0.85) * 1.15
    if cluster_boost > 0:
        core += min(2.6, cluster_boost)
        nice_cluster = matched_clusters[0].replace("_", " ").title()
        if nice_cluster not in reasons:
            reasons.append(nice_cluster)

    kw_weights: dict[str, float] = profile.get("keyword_weights", {})
    kw_hits: list[tuple[str, float]] = []
    for kw, w in kw_weights.items():
        if kw and kw.lower() in blob:
            kw_hits.append((kw, float(w)))
    if kw_hits:
        kw_hits.sort(key=lambda item: -item[1])
        core += min(2.0, sum(w for _, w in kw_hits[:3]) * 0.65)
        top_kw = kw_hits[0][0]
        if len(reasons) < 3 and top_kw.title() not in reasons:
            reasons.append(top_kw.title())

    # 5. Zone & day-of-week rhythm
    if zone:
        core += (float(profile.get("zone_weights", {}).get(zone, 1.0)) - 1.0) * 1.2

    if isinstance(start_at, str):
        try:
            start_at = datetime.fromisoformat(start_at.replace("Z", "+00:00"))
        except ValueError:
            start_at = None
    if isinstance(start_at, datetime):
        day_label = start_at.astimezone(LA_TZ).strftime("%a")
        day_w = float(profile.get("day_of_week_weights", {}).get(day_label, 1.0))
        core *= 0.85 + 0.15 * day_w

    if is_free:
        core += 0.25

    # Strongly suppress kids programming, pop throwbacks, and donor luncheons
    if has_negative_signal:
        core *= 0.12

    # 6. Stretch / Taste-Range Expansion score:
    # High when an event is high editorial quality (priority >= 2 or canon venue)
    # at a venue NOT yet in Chris's attended loop, OR bridging into an
    # underrepresented cluster/category.
    stretch = 0.0
    is_new_venue = attended_venue_hit == 0.0 and bool(venue_norm)
    in_canon = any(cv in venue_norm or venue_norm in cv for cv in DISCOVERY_VENUE_CANON) if venue_norm else False

    if is_new_venue and (auto_priority >= 2 or in_canon):
        stretch += 2.2 if in_canon else 1.5
        if auto_priority >= 3:
            stretch += 1.0
        if matched_clusters:
            # Adjacent bridge: touches a cluster Chris likes, in a brand-new room
            stretch += 0.9
        else:
            # True horizon expander: new discipline altogether
            stretch += 1.15
        if is_free:
            stretch += 0.35

    # Penalize routine/low-priority noise or off-taste programming for stretch
    if auto_priority <= 1 and not in_canon:
        stretch *= 0.4
    if has_negative_signal:
        stretch = 0.0

    # Decide tier
    is_stretch = False
    if core >= 5.2 or is_pinned:
        tier = "core_hit"
    elif stretch >= 3.2 and attended_venue_hit == 0.0:
        tier = "stretch_pick"
        is_stretch = True
        if "New Venue" not in reasons:
            reasons.insert(0, "Stretch · New Venue")
    elif core >= 3.3:
        tier = "solid"
    else:
        tier = "background"

    combined = round(core + (0.35 * stretch), 2)
    return TasteScore(
        score=combined,
        core_score=round(core, 2),
        stretch_score=round(stretch, 2),
        tier=tier,
        is_stretch=is_stretch,
        reasons=reasons[:3],
        matched_clusters=matched_clusters,
    )


def select_curated_slate(
    events: list[Any],
    profile: dict[str, Any] | None = None,
    limit: int = 25,
    max_per_venue: int = 3,
) -> tuple[list[tuple[Any, TasteScore]], list[tuple[Any, TasteScore]]]:
    """Select a balanced slate of (core_picks, stretch_picks) across the window.

    Guarantees:
      - No single venue exceeds `max_per_venue` slots
      - Category diversity (no single category takes >55% of core slots)
      - Explicit `stretch_ratio` slots reserved for range-expanding discoveries
    """
    if profile is None:
        profile = load_taste_profile()

    if not events:
        return [], []

    scored = [(ev, score_event_taste(ev, profile)) for ev in events]
    effective_limit = min(limit, len(scored))
    stretch_ratio = float(profile.get("stretch_ratio", 0.28))
    if effective_limit >= 6:
        stretch_target = max(2, int(round(effective_limit * stretch_ratio)))
    elif effective_limit >= 3:
        stretch_target = max(1, int(round(effective_limit * stretch_ratio)))
    else:
        stretch_target = 0
    core_target = max(1, effective_limit - stretch_target)

    used_ids: set[Any] = set()
    used_title_dates: set[tuple[str, str]] = set()
    venue_counts: dict[str, int] = {}
    category_counts: dict[str, int] = {}
    max_per_cat = max(2, int(math.ceil(core_target * 0.55)))

    def _ev_key(ev: Any) -> Any:
        return _event_field(ev, "id") or (
            _event_field(ev, "title"),
            str(_event_field(ev, "start_at")),
        )

    def _ev_title_date(ev: Any) -> tuple[str, str]:
        raw_start = _event_field(ev, "start_at")
        if isinstance(raw_start, datetime):
            d = raw_start.astimezone(LA_TZ).date().isoformat()
        else:
            d = str(raw_start or "")[:10]
        return (normalize_title_key(_event_field(ev, "title")), d)

    def _can_take(ev: Any, enforce_cat_cap: bool = True) -> bool:
        key = _ev_key(ev)
        if key in used_ids:
            return False
        td = _ev_title_date(ev)
        if td[0] and td in used_title_dates:
            return False
        v = normalize_venue(_event_field(ev, "venue_name") or _event_field(ev, "venue") or "unknown")
        if v not in GENERIC_VENUE_STRINGS and venue_counts.get(v, 0) >= max_per_venue:
            return False
        cat = str(_event_field(ev, "category", "other") or "other")
        if enforce_cat_cap and category_counts.get(cat, 0) >= max_per_cat:
            return False
        return True

    def _mark_taken(ev: Any) -> None:
        used_ids.add(_ev_key(ev))
        td = _ev_title_date(ev)
        if td[0]:
            used_title_dates.add(td)
        v = normalize_venue(_event_field(ev, "venue_name") or _event_field(ev, "venue") or "unknown")
        venue_counts[v] = venue_counts.get(v, 0) + 1
        cat = str(_event_field(ev, "category", "other") or "other")
        category_counts[cat] = category_counts.get(cat, 0) + 1

    # 1. Select core hits first
    core_candidates = sorted(
        scored,
        key=lambda item: (-item[1].core_score, str(_event_field(item[0], "start_at", ""))),
    )
    core_picks: list[tuple[Any, TasteScore]] = []
    for ev, ts in core_candidates:
        if len(core_picks) >= core_target:
            break
        if ts.core_score < 1.5:
            continue
        if _can_take(ev, enforce_cat_cap=True):
            core_picks.append((ev, ts))
            _mark_taken(ev)

    # Relax category cap if needed to reach core_target
    if len(core_picks) < core_target:
        for ev, ts in core_candidates:
            if len(core_picks) >= core_target:
                break
            if ts.core_score < 1.5:
                continue
            if _can_take(ev, enforce_cat_cap=False):
                core_picks.append((ev, ts))
                _mark_taken(ev)

    # 2. Select stretch / taste-expansion picks
    stretch_candidates = sorted(
        scored,
        key=lambda item: (-item[1].stretch_score, -item[1].score, str(_event_field(item[0], "start_at", ""))),
    )
    stretch_picks: list[tuple[Any, TasteScore]] = []
    for ev, ts in stretch_candidates:
        if len(stretch_picks) >= stretch_target:
            break
        if ts.stretch_score < 1.5:
            continue
        if _can_take(ev, enforce_cat_cap=False):
            # Mark as stretch in the returned score object so downstream templates
            # always render stretch badges cleanly.
            reasons = list(ts.reasons)
            if not any("Stretch" in r for r in reasons):
                reasons.insert(0, "Stretch · Range Expansion")
            tagged = TasteScore(
                score=ts.score,
                core_score=ts.core_score,
                stretch_score=ts.stretch_score,
                tier="stretch_pick",
                is_stretch=True,
                reasons=reasons[:3],
                matched_clusters=ts.matched_clusters,
            )
            stretch_picks.append((ev, tagged))
            _mark_taken(ev)

    return core_picks, stretch_picks


def ingest_attended_events(
    records: list[dict[str, Any]],
    profile: dict[str, Any] | None = None,
    source_label: str = "email",
    save: bool = True,
    path: str | Path | None = None,
) -> dict[str, Any]:
    """Merge attended event records into the taste profile and recalibrate weights.

    Each record should contain at least `title` and ideally `venue`, `date`,
    `category`, `sender`, `keywords`.
    """
    if profile is None:
        profile = load_taste_profile(path)

    existing = list(profile.get("attended_events", []))
    seen_sigs = {
        (
            normalize_venue(e.get("venue")),
            re.sub(r"\W+", "", (e.get("title") or "").lower())[:40],
            str(e.get("date") or "")[:10],
        )
        for e in existing
    }

    added = 0
    for rec in records:
        title = (rec.get("title") or "").strip()
        if not title:
            continue
        venue = (rec.get("venue") or "").strip()
        date_str = str(rec.get("date") or "")[:10]
        sig = (
            normalize_venue(venue),
            re.sub(r"\W+", "", title.lower())[:40],
            date_str,
        )
        if sig in seen_sigs:
            continue
        seen_sigs.add(sig)
        existing.append(
            {
                "title": title,
                "venue": venue,
                "date": date_str,
                "category": rec.get("category") or "other",
                "sender": rec.get("sender") or source_label,
                "keywords": list(rec.get("keywords") or []),
            }
        )
        added += 1

    # Recompute weights cleanly from the full attended history so repeated
    # imports remain idempotent and recency-weighted.
    today = datetime.now(LA_TZ).date()
    venue_scores: dict[str, float] = {}
    cat_counts: dict[str, float] = {}
    cluster_counts: dict[str, float] = {}
    kw_scores: dict[str, float] = dict(default_taste_profile()["keyword_weights"])
    dow_counts: dict[str, float] = {}

    for ev in existing:
        recency_w = 1.0
        if ev.get("date"):
            try:
                ev_date = date.fromisoformat(ev["date"][:10])
                age_days = max(0, (today - ev_date).days)
                # Half-life of 365 days: recent concerts/shows count more, older stays meaningful
                recency_w = math.pow(0.5, age_days / 365.0)
                dow = ev_date.strftime("%a")
                dow_counts[dow] = dow_counts.get(dow, 0.0) + recency_w
            except ValueError:
                pass

        v_norm = normalize_venue(ev.get("venue"))
        if v_norm:
            venue_scores[v_norm] = round(venue_scores.get(v_norm, 0.0) + recency_w, 3)

        cat = ev.get("category") or "other"
        cat_counts[cat] = cat_counts.get(cat, 0.0) + recency_w

        blob = f"{ev.get('title', '')} {ev.get('venue', '')} {' '.join(ev.get('keywords', []))}"
        for c in detect_clusters(blob):
            cluster_counts[c] = cluster_counts.get(c, 0.0) + recency_w

        for kw in ev.get("keywords", []):
            k = str(kw).strip().lower()
            if len(k) >= 3:
                kw_scores[k] = round(min(2.5, kw_scores.get(k, 0.4) + 0.35 * recency_w), 3)

    # Blend baseline weights with observed history
    base = default_taste_profile()
    new_cat_weights = dict(base["category_weights"])
    if cat_counts:
        max_cat = max(cat_counts.values())
        for cat, val in cat_counts.items():
            baseline_w = base["category_weights"].get(cat, 1.0)
            new_cat_weights[cat] = round(baseline_w + 0.45 * (val / max_cat), 3)

    new_cluster_weights = dict(base["cluster_weights"])
    if cluster_counts:
        max_cl = max(cluster_counts.values())
        for cl, val in cluster_counts.items():
            baseline_w = base["cluster_weights"].get(cl, 1.0)
            new_cluster_weights[cl] = round(baseline_w + 0.50 * (val / max_cl), 3)

    new_dow_weights = dict(base["day_of_week_weights"])
    if dow_counts:
        avg_dow = sum(dow_counts.values()) / max(1, len(dow_counts))
        for d, val in dow_counts.items():
            ratio = val / max(0.01, avg_dow)
            new_dow_weights[d] = round(max(0.8, min(1.35, 0.95 + 0.18 * ratio)), 3)

    profile["attended_events"] = sorted(
        existing, key=lambda e: str(e.get("date") or ""), reverse=True
    )
    profile["venue_weights"] = dict(
        sorted(venue_scores.items(), key=lambda item: -item[1])[:80]
    )
    profile["category_weights"] = new_cat_weights
    profile["cluster_weights"] = new_cluster_weights
    profile["keyword_weights"] = dict(
        sorted(kw_scores.items(), key=lambda item: -item[1])[:100]
    )
    profile["day_of_week_weights"] = new_dow_weights

    sources = set(profile.get("calibration_sources", []))
    sources.add(source_label)
    profile["calibration_sources"] = sorted(sources)

    if save:
        save_taste_profile(profile, path)

    return summarize_taste_profile(profile, newly_added=added)


def summarize_taste_profile(
    profile: dict[str, Any] | None = None,
    newly_added: int = 0,
) -> dict[str, Any]:
    """Return a compact, API-ready summary of Chris's calibrated taste model."""
    if profile is None:
        profile = load_taste_profile()

    attended = profile.get("attended_events", [])
    top_venues = sorted(
        profile.get("venue_weights", {}).items(), key=lambda item: -item[1]
    )[:8]
    top_categories = sorted(
        profile.get("category_weights", {}).items(), key=lambda item: -item[1]
    )[:6]
    top_clusters = sorted(
        profile.get("cluster_weights", {}).items(), key=lambda item: -item[1]
    )[:6]

    visited_venues = set(profile.get("venue_weights", {}).keys())
    unexplored_canon = sorted(
        v.title()
        for v in DISCOVERY_VENUE_CANON
        if not any(v in seen or seen in v for seen in visited_venues)
    )[:10]

    return {
        "attended_count": len(attended),
        "newly_added": newly_added,
        "updated_at": profile.get("updated_at"),
        "calibration_sources": profile.get("calibration_sources", []),
        "stretch_ratio": profile.get("stretch_ratio", 0.28),
        "top_venues": [{"venue": v.title(), "weight": w} for v, w in top_venues],
        "top_categories": [{"category": c, "weight": w} for c, w in top_categories],
        "top_clusters": [{"cluster": c, "weight": w} for c, w in top_clusters],
        "stretch_venues_to_explore": unexplored_canon,
    }


def format_taste_context_for_prompt(profile: dict[str, Any] | None = None) -> str:
    """Format a compact taste & stretch-range instruction block for Claude."""
    if profile is None:
        profile = load_taste_profile()
    summary = summarize_taste_profile(profile)
    lines = ["READER TASTE PROFILE & RANGE CALIBRATION:"]
    if summary["attended_count"] > 0:
        venues = ", ".join(v["venue"] for v in summary["top_venues"][:6])
        clusters = ", ".join(c["cluster"].replace("_", " ") for c in summary["top_clusters"][:4])
        lines.append(
            f"- Calibrated from {summary['attended_count']} attended events. "
            f"Proven rooms: {venues or 'varied LA venues'}. "
            f"Core affinities: {clusters}."
        )
    else:
        lines.append(
            "- Baseline LA profile: architecture & design talks, repertory cinema (35mm/restorations), "
            "electronic/experimental & jazz live music, museum exhibitions, and coastal/surf culture."
        )
    lines.append(
        "- Range mandate: include at least ONE [STRETCH] pick from a high-signal venue or discipline "
        "outside the reader's recent habitual venues so the calendar expands taste rather than repeating it."
    )
    return "\n".join(lines)
