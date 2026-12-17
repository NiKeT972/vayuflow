"""Match the same physical station across sources.

The same station appears as e.g. ``"Bandra Kurla Complex, Mumbai - MPCB"`` in CPCB and as
``"Bandra Kurla Complex, Mumbai - MPCB"`` or ``"BKC"`` in OpenAQ, with coordinates that
can differ by tens of metres. We score candidates on distance and normalised-name similarity.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from rapidfuzz import fuzz

EARTH_RADIUS_M = 6_371_008.8

_NOISE = re.compile(
    r"\b(mumbai|navi mumbai|thane|maharashtra|mpcb|cpcb|iitm|bmc|safar|station|"
    r"monitoring|caaqms|aqms)\b",
    re.I,
)


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def normalise_name(name: str) -> str:
    s = name.lower().replace("_", " ")
    s = _NOISE.sub(" ", s)
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def operator_of(name: str) -> str | None:
    m = re.search(r"-\s*(MPCB|IITM|BMC|CPCB)\s*$", name.strip(), re.I)
    return m.group(1).upper() if m else None


def name_similarity(a: str, b: str) -> float:
    na, nb = normalise_name(a), normalise_name(b)
    if not na or not nb:
        return 0.0
    # token_set alone scores "colaba" vs "navy nagar colaba" as 100 (subset match);
    # averaging with token_sort penalises the extra tokens.
    return (fuzz.token_set_ratio(na, nb) + fuzz.token_sort_ratio(na, nb)) / 2


class Confidence(StrEnum):
    HIGH = "high"  # < 300 m and names agree
    MEDIUM = "medium"  # < 300 m but names differ, or names agree and < 1 km
    REVIEW = "review"  # nearest candidate is a weak match: needs a human


@dataclass(frozen=True)
class Station:
    source: str
    source_id: str
    name: str
    lat: float | None
    lon: float | None
    last_seen: datetime | None = None  # None = unknown (CPCB) or never


@dataclass(frozen=True)
class MatchCandidate:
    left: Station
    right: Station | None
    distance_m: float | None
    name_score: float
    confidence: Confidence
    reason: str


EXACT_NAME_RADIUS_M = 2_000
RETIRED_AFTER = timedelta(days=7)  # a holder silent this much longer than its rival yields


def classify(distance_m: float | None, name_score: float) -> tuple[Confidence, str]:
    if distance_m is None:
        if name_score >= 90:
            return Confidence.MEDIUM, "no coordinates; strong name match"
        return Confidence.REVIEW, "no coordinates"
    if distance_m < 300 and name_score >= 70:
        return Confidence.HIGH, "within 300 m, names agree"
    if distance_m < EXACT_NAME_RADIUS_M and name_score >= 99.5:
        # CPCB station names are unique and carry the operator ("... - IITM"); providers
        # sometimes publish coordinates ~1 km off (BKC IITM: 19.0535 vs 19.0627).
        return Confidence.HIGH, "identical name, coordinates < 2 km apart"
    if distance_m < 300:
        return Confidence.MEDIUM, "within 300 m, names differ"
    if distance_m < 1000 and name_score >= 85:
        return Confidence.MEDIUM, "names agree, 300 m-1 km apart"
    return Confidence.REVIEW, "no candidate within 300 m with a matching name"


def best_matches(left: list[Station], right: list[Station]) -> list[MatchCandidate]:
    """For each station on the left, pick the best right-hand station.

    Score: name similarity minus a distance penalty (1 point per 20 m, capped), so a
    same-named station 50 m away beats a differently named one 10 m away.
    A right-hand station is used at most once (greedy by score). On equal scores the
    station heard from most recently wins: OpenAQ often lists one instrument twice (a
    retired feed and its live replacement, same name and coordinates), and only the live
    one should take the CPCB identity.
    """
    scored: list[tuple[float, datetime, int, int, float | None, float]] = []
    for i, ls in enumerate(left):
        for j, rs in enumerate(right):
            dist = (
                haversine_m(ls.lat, ls.lon, rs.lat, rs.lon)
                if None not in (ls.lat, ls.lon, rs.lat, rs.lon)
                else None
            )
            if dist is not None and dist > 5_000:
                continue
            ns = name_similarity(ls.name, rs.name)
            penalty = 50.0 if dist is None else min(dist / 20.0, 100.0)
            lo, ro = operator_of(ls.name), operator_of(rs.name)
            if lo and ro and lo != ro:  # MPCB vs IITM at one site are separate instruments
                penalty += 30.0
            recency = max(_seen(ls), _seen(rs))
            scored.append((ns - penalty, recency, i, j, dist, ns))

    scored.sort(key=lambda t: (t[0], t[1]), reverse=True)
    used_l: set[int] = set()
    used_r: set[int] = set()
    chosen: dict[int, MatchCandidate] = {}
    for _score, _recency, i, j, dist, ns in scored:
        if i in used_l or j in used_r:
            continue
        conf, reason = classify(dist, ns)
        chosen[i] = MatchCandidate(left[i], right[j], dist, ns, conf, reason)
        used_l.add(i)
        used_r.add(j)

    out: list[MatchCandidate] = []
    for i, ls in enumerate(left):
        out.append(
            chosen.get(i)
            or MatchCandidate(ls, None, None, 0.0, Confidence.REVIEW, "no candidate within 5 km")
        )
    return out


def _retired(holder_seen: datetime | None, rival_seen: datetime | None) -> bool:
    """True when the current holder has gone quiet and the rival is clearly the live feed."""
    if rival_seen is None or holder_seen is None:  # unknown: never take a station on a guess
        return False
    return rival_seen - holder_seen > RETIRED_AFTER


def _seen(st: Station) -> datetime:
    return st.last_seen or _NEVER


_NEVER = datetime.min.replace(tzinfo=UTC)


# ------------------------------------------------------------------ silver station_map
ANCHOR_SOURCE = "cpcb"  # CPCB names are the canonical station identity
STICKY = frozenset({"anchor", "high", "manual"})


def station_slug(name: str) -> str:
    """'Bandra Kurla Complex, Mumbai - MPCB' -> 'bandra-kurla-complex-mumbai-mpcb'.

    Keeps the operator suffix: MPCB and IITM instruments at one site are separate series.
    """
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


@dataclass(frozen=True)
class MapRow:
    source: str
    source_station_id: str
    station_key: str
    source_name: str
    lat: float | None
    lon: float | None
    operator: str | None
    match_confidence: str
    match_reason: str | None = None
    candidate_station_key: str | None = None
    distance_m: float | None = None
    name_score: float | None = None


def resolve_stations(observed: list[Station], existing: list[MapRow]) -> list[MapRow]:
    """Assign a ``station_key`` to every observed (source, id).

    - CPCB stations anchor the identity: key = slug of the CPCB name.
    - Other sources merge into a CPCB key only on a HIGH match (< 300 m and names agree).
      MEDIUM/REVIEW keep their own key and record the candidate for a human: a wrong merge
      corrupts the fact table, a missed merge only leaves two series.
    - Rows already 'anchor'/'high'/'manual' are never re-resolved; others are, so a station
      matched before CPCB metadata arrived (CPCB down) gets upgraded later.

    Returns the rows to upsert (new or changed); unchanged rows are omitted.
    """
    known = {(r.source, r.source_station_id): r for r in existing}
    out: dict[tuple[str, str], MapRow] = {}

    anchors: dict[str, MapRow] = {
        r.source_station_id: r for r in existing if r.source == ANCHOR_SOURCE
    }
    for st in observed:
        if st.source != ANCHOR_SOURCE or (st.source, st.source_id) in known:
            continue
        row = MapRow(st.source, st.source_id, station_slug(st.name), st.name, st.lat, st.lon,
                     operator_of(st.name), "anchor", "cpcb is the canonical identity")  # fmt: skip
        out[(st.source, st.source_id)] = anchors[st.source_id] = row

    anchor_stations = [
        Station(ANCHOR_SOURCE, a.source_station_id, a.source_name, a.lat, a.lon)
        for a in anchors.values()
    ]
    # Which source feed already holds each anchor. One feed per (source, anchor): OpenAQ
    # lists some instruments twice (a retired feed and its live replacement), and a second
    # merge into a taken anchor would double that station's series.
    claimed: dict[tuple[str, str], str] = {
        (r.source, r.station_key): r.source_station_id
        for r in existing
        if r.source != ANCHOR_SOURCE and r.match_confidence in STICKY
    }
    seen = {(s.source, s.source_id): s.last_seen for s in observed}
    pending = []
    for st in {(s.source, s.source_id): s for s in observed}.values():
        prev = known.get((st.source, st.source_id))
        if st.source != ANCHOR_SOURCE and (prev is None or prev.match_confidence not in STICKY):
            pending.append(st)
    for cand in best_matches(pending, anchor_stations) if anchor_stations else []:
        st, anchor = cand.left, cand.right
        anchor_key = anchors[anchor.source_id].station_key if anchor else None
        own_key = f"{st.source}-{station_slug(st.source_id)}"
        merged = cand.confidence is Confidence.HIGH and anchor_key is not None
        confidence, reason = cand.confidence.value, cand.reason
        holder = claimed.get((st.source, anchor_key)) if anchor_key else None
        if merged and holder not in (None, st.source_id):
            held = known[(st.source, holder)]
            if _retired(seen.get((st.source, holder)), st.last_seen):
                # the holder is a dead feed and this one is live: hand the station over
                out[(st.source, holder)] = replace(
                    held, station_key=f"{st.source}-{station_slug(holder)}",
                    match_confidence="review", candidate_station_key=anchor_key,
                    match_reason=f"superseded by live {st.source} {st.source_id}",
                )  # fmt: skip
                claimed[(st.source, anchor_key)] = st.source_id
            else:
                merged = False
                confidence = "review"
                reason = f"{anchor_key} already mapped to {st.source} {holder}"
        row = MapRow(
            st.source, st.source_id, anchor_key if merged and anchor_key else own_key,
            st.name, st.lat, st.lon, operator_of(st.name), confidence, reason,
            None if merged else anchor_key, cand.distance_m, round(cand.name_score, 1),
        )  # fmt: skip
        out[(st.source, st.source_id)] = row
    if not anchor_stations:
        for st in pending:
            out[(st.source, st.source_id)] = MapRow(
                st.source, st.source_id, f"{st.source}-{station_slug(st.source_id)}", st.name,
                st.lat, st.lon, operator_of(st.name), "review", "no cpcb stations known yet",
            )  # fmt: skip

    return [r for k, r in out.items() if known.get(k) != r]
