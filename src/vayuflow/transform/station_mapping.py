"""Match the same physical station across sources.

The same station appears as e.g. ``"Bandra Kurla Complex, Mumbai - MPCB"`` in CPCB and as
``"Bandra Kurla Complex, Mumbai - MPCB"`` or ``"BKC"`` in OpenAQ, with coordinates that
can differ by tens of metres. We score candidates on distance and normalised-name similarity.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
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


@dataclass(frozen=True)
class MatchCandidate:
    left: Station
    right: Station | None
    distance_m: float | None
    name_score: float
    confidence: Confidence
    reason: str


def classify(distance_m: float | None, name_score: float) -> tuple[Confidence, str]:
    if distance_m is None:
        if name_score >= 90:
            return Confidence.MEDIUM, "no coordinates; strong name match"
        return Confidence.REVIEW, "no coordinates"
    if distance_m < 300 and name_score >= 70:
        return Confidence.HIGH, "within 300 m, names agree"
    if distance_m < 300:
        return Confidence.MEDIUM, "within 300 m, names differ"
    if distance_m < 1000 and name_score >= 85:
        return Confidence.MEDIUM, "names agree, 300 m-1 km apart"
    return Confidence.REVIEW, "no candidate within 300 m with a matching name"


def best_matches(left: list[Station], right: list[Station]) -> list[MatchCandidate]:
    """For each station on the left, pick the best right-hand station.

    Score: name similarity minus a distance penalty (1 point per 20 m, capped), so a
    same-named station 50 m away beats a differently named one 10 m away.
    A right-hand station is used at most once (greedy by score).
    """
    scored: list[tuple[float, int, int, float | None, float]] = []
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
            scored.append((ns - penalty, i, j, dist, ns))

    scored.sort(key=lambda t: t[0], reverse=True)
    used_l: set[int] = set()
    used_r: set[int] = set()
    chosen: dict[int, MatchCandidate] = {}
    for _score, i, j, dist, ns in scored:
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
