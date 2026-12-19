"""Query-time scoring: v2-parity gate layer x v3 per-dimension value layer.

Scores are functions of (state, as_of) computed at query time only and are
NEVER stored: a stored score would make replay state clock-dependent and
break deterministic replay (decision 45).

P1-1.4 split (review §10.2): DB reads live in ONE loader
(``load_scoring_context``) that assembles a ``ScoringContext``; the
formulas (``score_row`` and everything under it) are pure functions of
(row, context, as_of) — no connection, no N+1 per-row queries, and the
same numbers whether scoring one memory or ranking all of them.

Gate factors port the production v2 hub formula (Get-MemoryScore):
    score_gate = status x confidence x evidence x authority x freshness x adoption
The value layer realizes the q/i/a/u model (mathematical-model.md):
    V = w_q*q + w_i*i + w_a*|a| + w_u*u
Converged 2026-09-01: confidence retains the production-v2 gate factor and is
also the q dimension in V; affect uses its absolute value (painful lessons matter);
adoption is a capped flag inside a saturating usage signal (no unbounded
self-reinforcement).

Freshness half-life (ADR 0016): the static volatility table is a cold-start
PRIOR; in the default 'live' mode, verified-use receipts raise it via a
survival lower bound (h = max(static, 1.5 x best observed gap), evidence
discounted by 2^(-silence/180d)) and the freshness anchor extends to any
receipt. mode='v2-parity' freezes the static table and the legacy recall
anchor. Everything derives from replay-materialized memory_events, so scores
stay pure functions of (state, as_of) and state_hash is untouched.
"""
from __future__ import annotations

import math
import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import pairwise

# ---- gate layer: v2 parity tables ------------------------------------------

STATUS_FACTOR = {"active": 1.0, "disputed": 0.3}   # any other status: 0.0
DEFAULT_CONFIDENCE = 0.5                            # missing/'unknown' belief
EVIDENCE_NONE = 0.3
EVIDENCE_PRESENT = 1.0
AUTHORITY_BY_KIND = {
    "test_result": 1.0, "git_commit": 1.0, "command_result": 1.0,
    "user_statement": 0.9,
    "external_document": 0.7, "file": 0.7, "git_diff": 0.7,
    "memory_event": 0.5,
    "note": 0.4,
}
AUTHORITY_FLOOR = 0.3                               # unknown kind / no evidence
ADOPTION_FACTOR = {1: 1.0, 0: 0.8}
DEFAULT_HALF_LIFE_DAYS = 30.0
# v2 hub production table (config.json scoring.half_life_days): gate freshness
# is volatility-dependent, 30 days as the fallback.
HALF_LIFE_DAYS = {"fast": 7.0, "medium": 30.0, "slow": 180.0}

# ---- empirical half-life (ADR 0016) -----------------------------------------
# Receipt timestamps are replay-materialized state (memory_events), so the
# empirical half-life is a pure function of state computed at query time:
# no schema change, no state_hash churn, order-insensitive by sorting.
#
# Design: interval evidence is a SURVIVAL LOWER BOUND, not a typical value.
# "Still used g days after the previous touch" proves the memory lived across
# g days, so h >= g (expanded by E, SM-2 style). Guardrails:
#   1. only verified use (usage/adoption receipts) extends the bound; bare
#      recall refreshes the anchor but never raises h (ADR 0013: retrieval
#      does not reinforce);
#   2. evidence decays: each observed gap is discounted 2^(-silence/TAU) at
#      as_of, so when receipts stop the boost ebbs back to the static prior
#      and growing age finishes the job — the dying-memory channel stays open
#      (expanding gaps cannot freeze a memory at freshness ~1);
#   3. the death certificate (supersede) is the status gate itself;
#   4. the ratchet is one-way: max(static, ĥ) can only raise h. Correcting an
#      OVERESTIMATED prior (fast mislabeled slow) needs a negative signal
#      (recall_miss-class receipt) — deferred to a future decision.
TOUCH_EVENT_KINDS = ("recall_receipt", "usage_receipt", "adoption_receipt")
VERIFIED_TOUCH_KINDS = ("usage_receipt", "adoption_receipt")
EXPANSION_FACTOR = 1.5         # ĥ = E x best observed verified gap
EVIDENCE_HALF_LIFE_DAYS = 180.0  # recency discount on gap evidence (guardrail 2)
MIN_HALF_LIFE_DAYS = 1.0
MAX_HALF_LIFE_DAYS = 365.0
SCORING_MODES = ("live", "v2-parity")
# Amendment (2026-09-02): the 7/30/180 table is demoted to a legacy PRIOR in
# live mode. Its excess over the flat default decays along the as_of axis
# with a 180d half-life, so the gradient retires without a score cliff:
#   prior(as_of) = 30 + (table - 30) * 2^(-(as_of - EPOCH)/180d)
# At/before EPOCH the table applies verbatim (zero-day parity); the decay
# hands over to receipt evidence via the max() ratchet inside the same
# 180-day mathematics. v2-parity never calls this — the raw table is its
# frozen contract.
LEGACY_PRIOR_EPOCH = datetime(2026, 9, 2, tzinfo=UTC)
PRIOR_FLAT_DAYS = DEFAULT_HALF_LIFE_DAYS
PRIOR_DECAY_DAYS = 180.0


def receipt_touches(conn: sqlite3.Connection,
                    memory_id: str | None = None) -> dict[str, list]:
    """Receipt touches per memory via the v2 event-subjects index
    (schema v2, review §9.1) — one indexed join instead of a full
    memory_events scan with per-row json.loads.

    Each entry is (ts, verified): verified marks usage/adoption receipts —
    the only touches that extend the survival bound (ADR 0016 guardrail 1).
    """
    touches: dict[str, list] = {}
    marks = ",".join("?" for _ in TOUCH_EVENT_KINDS)
    if memory_id is None:
        rows = conn.execute(
            f"SELECT s.memory_id, e.ts, e.kind FROM memory_event_subjects s"
            f" JOIN memory_events e ON e.event_id = s.event_id"
            f" WHERE s.role='subject' AND e.kind IN ({marks})",
            TOUCH_EVENT_KINDS)
    else:
        rows = conn.execute(
            f"SELECT s.memory_id, e.ts, e.kind FROM memory_event_subjects s"
            f" JOIN memory_events e ON e.event_id = s.event_id"
            f" WHERE s.role='subject' AND e.kind IN ({marks})"
            f" AND s.memory_id=?",
            (*TOUCH_EVENT_KINDS, memory_id))
    for mid, ts, kind in rows:
        touches.setdefault(str(mid), []).append(
            (str(ts), kind in VERIFIED_TOUCH_KINDS))
    if memory_id is not None:
        return {memory_id: touches.get(memory_id, [])}
    return touches


def legacy_prior(volatility, as_of: datetime) -> float:
    """Live-mode ratchet floor: the volatility table as a decaying legacy
    prior (ADR 0016 amendment). At/before the epoch the table applies
    verbatim — zero-day bit parity with pre-amendment scoring."""
    table = HALF_LIFE_DAYS.get(str(volatility), DEFAULT_HALF_LIFE_DAYS)
    if as_of <= LEGACY_PRIOR_EPOCH:
        return table
    excess = table - PRIOR_FLAT_DAYS
    if excess == 0.0:
        return table
    age_days = (as_of - LEGACY_PRIOR_EPOCH).total_seconds() / 86400.0
    return PRIOR_FLAT_DAYS + excess * 0.5 ** (age_days / PRIOR_DECAY_DAYS)


def effective_half_life(recorded_at, touches: list, volatility,
                        as_of: datetime) -> dict:
    """Survival-bound half-life from receipt rhythm (ADR 0016).

    Touch points are UTC DATES — recorded_at plus one date per receipt — so
    bursts within a single day collapse to one touch and cannot masquerade
    as a fast rhythm. Only gaps ENDING at a verified touch count: each proves
    survival across that gap. Evidence is discounted by 2^(-silence/TAU) and
    the result is a one-way ratchet: days = max(prior, E x best_gap).
    Receipts after as_of are ignored (no lookahead). Deterministic.

    Risk markers (amendment): support = gaps within [best/2, best]
    (discounted), confidence = support/(support+2), fallback_days =
    leave-one-out floor (best gap removed). They order Dream review lists;
    they never gate baseline membership."""
    h_static = HALF_LIFE_DAYS.get(str(volatility), DEFAULT_HALF_LIFE_DAYS)
    prior = legacy_prior(volatility, as_of)
    detail = {"static_days": h_static, "prior_days": round(prior, 4),
              "empirical_days": None, "evidence": 0, "best_gap_days": None,
              "support": 0, "confidence": 0.0,
              "fallback_days": round(prior, 4), "days": prior}
    days: dict = {}
    rec = _parse_ts(recorded_at)
    if rec is not None:
        days[rec.date()] = False
    for ts, verified in touches:
        t = _parse_ts(ts)
        if t is None or t > as_of:
            continue                      # no lookahead
        d = t.date()
        days[d] = days.get(d, False) or bool(verified)
    ordered = sorted(days)
    scored: list[float] = []
    for prev, cur in pairwise(ordered):
        if not days[cur]:
            continue                      # recall touches never raise h
        gap = (cur - prev).days
        if gap <= 0:
            continue
        silence = (as_of.date() - cur).days
        scored.append(gap * 0.5 ** (silence / EVIDENCE_HALF_LIFE_DAYS))
    if not scored:
        return detail
    scored.sort(reverse=True)
    best = scored[0]
    h_emp = min(max(EXPANSION_FACTOR * best, MIN_HALF_LIFE_DAYS),
                MAX_HALF_LIFE_DAYS)
    support = sum(1 for v in scored if v >= best / 2.0)
    second = scored[1] if len(scored) > 1 else 0.0
    fallback = (max(prior, min(max(EXPANSION_FACTOR * second,
                                   MIN_HALF_LIFE_DAYS), MAX_HALF_LIFE_DAYS))
                if second > 0 else prior)
    detail.update(empirical_days=round(h_emp, 4), evidence=len(scored),
                  best_gap_days=round(best, 4), support=support,
                  confidence=round(support / (support + 2.0), 4),
                  fallback_days=round(fallback, 4),
                  days=round(max(prior, h_emp), 4))
    return detail


def live_anchor(recorded_at, last_recalled_at, touches: list,
                as_of: datetime) -> datetime | None:
    """Live-mode freshness anchor: the last time the memory demonstrably
    surfaced — max(recorded_at, last_recalled_at, any receipt ts <= as_of).
    v2-parity keeps the legacy anchor max(recorded, last_recalled)."""
    candidates = [_parse_ts(recorded_at), _parse_ts(last_recalled_at)]
    candidates.extend(t for t in (_parse_ts(ts) for ts, _ in touches)
                      if t is not None and t <= as_of)
    candidates = [c for c in candidates if c is not None]
    return max(candidates) if candidates else None


def _parse_ts(text) -> datetime | None:
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(str(text))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def normalize_as_of(as_of) -> datetime:
    if isinstance(as_of, datetime):
        return as_of if as_of.tzinfo else as_of.replace(tzinfo=UTC)
    parsed = _parse_ts(as_of)
    if parsed is None:
        raise ValueError(f"invalid as_of: {as_of!r}")
    return parsed


def _decay(anchor: datetime, half_life_days: float, as_of: datetime) -> float:
    age_days = (as_of - anchor).total_seconds() / 86400.0
    if age_days <= 0:
        return 1.0
    return 0.5 ** (age_days / half_life_days)


def freshness(recorded_at, last_recalled_at, volatility, level,
              as_of: datetime, half_life_days: float | None = None) -> float:
    """Half-life decay anchored at max(recorded, last_recalled) — recall
    refreshes. Locked rules and volatility='none' never decay.

    half_life_days=None selects the static v2 volatility table
    (fast 7d / medium 30d / slow 180d). This legacy anchor is the v2-parity
    definition; live scoring uses live_anchor + effective_half_life
    (ADR 0016)."""
    if level == "locked" or volatility == "none":
        return 1.0
    anchors = [t for t in (_parse_ts(recorded_at), _parse_ts(last_recalled_at))
               if t is not None]
    if not anchors:
        return 1.0
    half_life = (half_life_days if half_life_days
                 else HALF_LIFE_DAYS.get(str(volatility), DEFAULT_HALF_LIFE_DAYS))
    return _decay(max(anchors), half_life, as_of)


# ---- value layer: v3 q/i/a/u ------------------------------------------------

WEIGHTS = {"q": 0.4, "i": 0.3, "a": 0.1, "u": 0.2}
DEFAULT_IMPORTANCE = 0.5                            # null importance -> neutral
USAGE_SATURATION = 5.0                              # u = 1 - exp(-signals/5)
ADOPTION_SIGNAL = 2.0                               # verified adoption counts double


def value_factors(row: tuple) -> dict:
    (_mid, _mtype, _level, _status, _scope, confidence, importance, affect,
     _ra, _lr, recall_count, usage_count, adopted, _payload) = row
    q = float(confidence) if isinstance(confidence, (int, float)) else DEFAULT_CONFIDENCE
    i = float(importance) if isinstance(importance, (int, float)) else DEFAULT_IMPORTANCE
    a = abs(float(affect)) if isinstance(affect, (int, float)) else 0.0
    signals = recall_count + usage_count + ADOPTION_SIGNAL * (1 if adopted else 0)
    u = 1.0 - math.exp(-signals / USAGE_SATURATION)
    v = (WEIGHTS["q"] * q + WEIGHTS["i"] * i + WEIGHTS["a"] * a
         + WEIGHTS["u"] * u)
    return {"q": round(q, 4), "i": round(i, 4), "a": round(a, 4),
            "u": round(u, 4), "V": round(v, 4)}


# ---- context layer (P1-1.4): ONE loader, pure formulas above ---------------

_SCORED_COLUMNS = ("memory_id, type, level, status, scope, confidence, importance,"
                   " affect, recorded_at, last_recalled_at, recall_count,"
                   " usage_count, adopted, payload_json")


@dataclass
class ScoringContext:
    """Everything the formulas need, read from the projection in three
    indexed queries (review §10.2): scored rows, evidence kinds per
    memory via the v2 links table, receipt touches via the v2 subjects
    table. The scorer below never touches a connection."""
    rows: list[tuple] = field(default_factory=list)
    kinds_by_memory: dict[str, list[str]] = field(default_factory=dict)
    touches_by_id: dict[str, list] = field(default_factory=dict)

    def for_memory(self, memory_id: str) -> tuple | None:
        for row in self.rows:
            if row[0] == memory_id:
                return row
        return None


def load_scoring_context(conn: sqlite3.Connection, as_of=None, *,
                         mode: str = "live",
                         memory_id: str | None = None) -> ScoringContext:
    """Repository-style loader (review §10.2): the ONLY place scoring
    reads SQLite. One query per dimension — no per-row N+1 — and the
    same numbers for one-memory scoring and full ranking."""
    if mode not in SCORING_MODES:
        raise ValueError(f"unknown scoring mode {mode!r}")
    where = " WHERE status IN ('active','disputed')"
    args: tuple = ()
    if memory_id is not None:
        where = " WHERE memory_id=?"
        args = (memory_id,)
    rows = conn.execute(
        f"SELECT {_SCORED_COLUMNS} FROM memory_nodes{where}", args).fetchall()
    if not rows:
        return ScoringContext(rows=[])
    wanted = ",".join("?" for _ in rows)
    ids = tuple(r[0] for r in rows)
    kinds: dict[str, list[str]] = {}
    for mid, kind in conn.execute(
            f"SELECT l.memory_id, e.kind FROM memory_evidence_links l"
            f" LEFT JOIN memory_evidence e ON e.evidence_id=l.evidence_id"
            f" WHERE l.memory_id IN ({wanted}) ORDER BY l.memory_id,"
            f" l.ordinal", ids):
        if kind is not None:
            kinds.setdefault(str(mid), []).append(str(kind))
    touches = (receipt_touches(conn, memory_id) if mode == "live" else {})
    return ScoringContext(rows=rows, kinds_by_memory=kinds,
                          touches_by_id=touches)


def _row_volatility(payload_json) -> str:
    """Payload JSON is carried in the row tuple; volatility is the only
    field the formulas read from it (unpromoted key, review §9.3)."""
    import json
    try:
        return (json.loads(payload_json) or {}).get("volatility", "")
    except (ValueError, TypeError):
        return ""


def score_row(row: tuple, ctx: ScoringContext, as_of: datetime,
              mode: str = "live") -> dict:
    """PURE scorer: (row, context, as_of) -> score dict. No connection,
    no clock, deterministic — the property-testable core (P1-1.4)."""
    if mode not in SCORING_MODES:
        raise ValueError(f"unknown scoring mode {mode!r}")
    (mid, _mtype, level, status, _scope, confidence, _imp, _aff,
     recorded_at, last_recalled_at, _rc, _uc, adopted, payload_json) = row
    volatility = _row_volatility(payload_json)
    kinds = ctx.kinds_by_memory.get(mid, [])
    touches = ctx.touches_by_id.get(mid, ()) if mode == "live" else ()
    authority = max([AUTHORITY_BY_KIND.get(k, 0.0) for k in kinds]
                    + [AUTHORITY_FLOOR])
    confidence_factor = (float(confidence)
                         if isinstance(confidence, (int, float))
                         else DEFAULT_CONFIDENCE)
    if mode == "live":
        hl = {"mode": mode} | effective_half_life(recorded_at, touches,
                                                  volatility, as_of)
        anchor = live_anchor(recorded_at, last_recalled_at, touches, as_of)
        if level == "locked" or volatility == "none" or anchor is None:
            fresh = 1.0
        else:
            fresh = _decay(anchor, hl["days"], as_of)
    else:
        hl = {"mode": mode, "days": HALF_LIFE_DAYS.get(str(volatility),
                                                       DEFAULT_HALF_LIFE_DAYS)}
        fresh = freshness(recorded_at, last_recalled_at, volatility, level,
                          as_of)
    gate = {
        "status": STATUS_FACTOR.get(status, 0.0),
        "confidence": confidence_factor,
        "evidence": EVIDENCE_PRESENT if kinds else EVIDENCE_NONE,
        "authority": authority,
        "freshness": round(fresh, 4),
        "adoption": ADOPTION_FACTOR.get(1 if adopted else 0, 0.8),
    }
    value = value_factors(row)
    gate_product = math.prod(gate.values())
    return {"memory_id": mid,
            "score": round(gate_product * value["V"], 4),
            "gate": gate, "gate_product": round(gate_product, 4),
            "value": value, "half_life": hl}


def score_memory(conn: sqlite3.Connection, memory_id: str, as_of,
                 mode: str = "live") -> dict:
    """Score one memory at an explicit as_of. Deterministic; never stored."""
    as_of = normalize_as_of(as_of)
    ctx = load_scoring_context(conn, mode=mode, memory_id=memory_id)
    row = ctx.for_memory(memory_id)
    if row is None:
        raise ValueError(f"score: unknown memory {memory_id!r}")
    return score_row(row, ctx, as_of, mode=mode)


def rank(conn: sqlite3.Connection, as_of, limit: int | None = None,
         mode: str = "live") -> list[dict]:
    """Rank all recallable memories (status factor > 0) by score desc,
    memory_id asc as the deterministic tie-break. Scores computed live."""
    as_of = normalize_as_of(as_of)
    ctx = load_scoring_context(conn, mode=mode)
    scored = [score_row(row, ctx, as_of, mode=mode) for row in ctx.rows]
    scored.sort(key=lambda s: (-s["score"], s["memory_id"]))
    return scored[:limit] if limit is not None else scored
