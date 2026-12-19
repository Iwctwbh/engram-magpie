"""Memory-layer semantic ranking: member-level scoring, versioned card
aggregation, and the calibrated two-parameter gate (plan r2 P2/P3).

Pure numpy over caller-supplied UNIT vectors — no IO, no model, no web
imports. The web memory search (``engram_web.core.memory_search``) and the
offline row-fixture evaluator (``scripts/eval/eval_retrieval.py``) both
call THESE functions, so the fixture measures the shipped algorithm
instead of a parallel re-implementation. Lives in the embed layer beside
``similarity``: it is vector math, and the query layer stays
stdlib-pure (review §8.2).

Aggregation contract (``member-top2-v1``)::

    member_score(m) = cosine(query_unit, member_unit[m])
    row_score = w * best + (1 - w) * second        # w = MEMBER_TOP2_W
    single-member row: row_score = its member score

``contributed`` marks the members whose scores entered the aggregation
input (the top-2 by ``(score, id)``); every member stays in the response
with its own score, but non-contributors must never be presented as
query hits. The legacy ``row-mean-v1`` baseline (mean of RAW member
vectors, then normalized) lives here too — evaluation-only, kept so
before/after comparisons run through identical plumbing.

Gate contract (``gate-v1``, two calibrated parameters)::

    min_score  absolute evidence floor for a reliable row
    min_gap    required separation between the winner and the runner-up

    marginal_cluster = (s1 >= min_score > s2) and (s1 - s2) < min_gap
    row reliable <=> row_score >= min_score and not marginal_cluster
    everything else in the returned top-K is weak; no ranked rows at all
    is none.

The cluster rule encodes the observed weak-false-hit shape (the old
``doctor`` query: a tight 0.45x band with nothing separating the
"winner"): an absolute pass is only trusted when the top of the ranking
is NOT a marginal cluster. Two genuinely strong rows tied with each other
(``s2 >= min_score``) are both reliable; the gap only demotes a lone
pass that is epsilon ahead of sub-threshold noise. Threshold defaults
are calibrated on the local real model (see docs/algorithms/retrieval.md
§Memory-layer semantic recall); ``ENGRAM_SEM_GATE_MIN_SCORE`` /
``ENGRAM_SEM_GATE_MIN_GAP`` are the server-side config layer — the gate
never becomes a public API parameter (plan §9.3).
"""
from __future__ import annotations

import math
import os

import numpy as np

ROW_MEAN_KIND = "row-mean-v1"
MEMBER_TOP2_KIND = "member-top2-v1"
MEMBER_TOP2_W = 0.75
GATE_KIND = "gate-v1"

# Calibrated on the local Qwen3-Embedding model over the real ledger
# (before/after artifacts 8321-after-*, 2026-09): with the instruction
# query contract and member-top2 aggregation the observed dev bands are
# irrelevant-topic noise ≤ ~0.34, adjacent-but-off-topic 0.35–0.43, and
# topical true hits 0.40–0.64 with winner gaps ≥ ~0.04 (e.g. 显卡→W6800
# row 0.405/gap 0.039, GPU 0.415/0.039, 医生 cross-language 0.408/0.072;
# noise gaps ≈ 0.00–0.02). 0.40/0.03 recovers the true-hit band while
# keeping nonsense queries (quantum embroidery 0.339/gap 0.002) weak.
# Overridable via env for server-side tuning only.
DEFAULT_GATE_MIN_SCORE = 0.40
DEFAULT_GATE_MIN_GAP = 0.03

RELIABLE = "reliable"
WEAK = "weak"
NONE = "none"


def member_scores(qv: np.ndarray, unit_by_id: dict[str, np.ndarray],
                  member_ids) -> list[tuple[float, str]]:
    """Per-member cosine ``(score, member_id)`` against the unit query
    vector, sorted ``(-score, id)``. Members without a usable vector are
    skipped (their card text still renders, unscored)."""
    out: list[tuple[float, str]] = []
    seen: set[str] = set()
    for mid in member_ids:
        if not isinstance(mid, str) or mid in seen:
            continue
        seen.add(mid)
        v = unit_by_id.get(mid)
        if v is None:
            continue
        score = float(np.dot(qv, v))
        if not math.isfinite(score):
            score = 0.0
        out.append((score, mid))
    out.sort(key=lambda t: (-t[0], t[1]))
    return out


def aggregate_top2(scores: list[tuple[float, str]],
                   *, w: float = MEMBER_TOP2_W) -> dict:
    """``member-top2-v1`` card score from a ``(-score, id)`` sorted list.

    Explicit two parameters instead of the drafted ``max + mean(top2)``
    form, where ``max`` was double-counted (effective 0.875/0.125 while
    reading as 0.75/0.25). A single-member row scores as itself."""
    if not scores:
        raise ValueError("aggregate_top2 needs at least one member score")
    if not 0.0 <= w <= 1.0:
        raise ValueError("w must be within [0, 1]")
    best_score, best_id = scores[0]
    if len(scores) == 1:
        row_score = best_score
        contributed = [best_id]
    else:
        second_score = scores[1][0]
        row_score = w * best_score + (1.0 - w) * second_score
        contributed = [scores[0][1], scores[1][1]]
    return {
        "score": row_score,
        "best_member_id": best_id,
        "best_member_score": best_score,
        "contributed": contributed,
    }


def row_mean_score(qv: np.ndarray, raw_by_id: dict[str, np.ndarray],
                   member_ids) -> float | None:
    """Legacy ``row-mean-v1`` baseline: mean of RAW member vectors,
    normalized, vs the unit query vector. Evaluation-only — production
    ranking is :func:`aggregate_top2`."""
    members = [raw_by_id[m] for m in member_ids or []
               if isinstance(m, str) and m in raw_by_id]
    if not members:
        return None
    mean = np.asarray(members, dtype=np.float32).mean(axis=0)
    norm = float(np.linalg.norm(mean))
    if norm <= 0 or not math.isfinite(norm):
        return None
    score = float(np.dot(qv, mean / norm))
    return score if math.isfinite(score) else None


def gate_rows(ranked_scores: list[float], *, min_score: float,
              min_gap: float) -> tuple[str, list[str]]:
    """Two-parameter gate over a full PRE-GATE ranking (descending).

    Returns ``(verdict, confidences)``: the query-level verdict
    (``reliable``/``weak``/``none``) and one confidence label per ranked
    row, in ranking order. See the module docstring for the cluster
    rule; a lone candidate is fully separable (runner-up 0.0)."""
    if not 0.0 <= min_score <= 1.0 or not 0.0 <= min_gap <= 1.0:
        raise ValueError("gate parameters must be within [0, 1]")
    if not ranked_scores:
        return NONE, []
    s1 = ranked_scores[0]
    s2 = ranked_scores[1] if len(ranked_scores) > 1 else 0.0
    marginal_cluster = (s1 >= min_score > s2) and (s1 - s2) < min_gap
    labels = [RELIABLE if (s >= min_score and not marginal_cluster) else WEAK
              for s in ranked_scores]
    verdict = RELIABLE if RELIABLE in labels else WEAK
    return verdict, labels


def gate_params(min_score: float | None = None,
                min_gap: float | None = None) -> dict:
    """Resolve gate parameters: explicit args win, then the env config
    layer, then the calibrated defaults. Invalid env values raise — a
    mistyped threshold must fail loudly, never silently mis-gate."""
    if min_score is None:
        raw = os.environ.get("ENGRAM_SEM_GATE_MIN_SCORE")
        if raw is not None:
            min_score = float(raw)
    if min_gap is None:
        raw = os.environ.get("ENGRAM_SEM_GATE_MIN_GAP")
        if raw is not None:
            min_gap = float(raw)
    min_score = DEFAULT_GATE_MIN_SCORE if min_score is None else float(min_score)
    min_gap = DEFAULT_GATE_MIN_GAP if min_gap is None else float(min_gap)
    if not 0.0 <= min_score <= 1.0 or not 0.0 <= min_gap <= 1.0:
        raise ValueError("gate parameters must be within [0, 1]")
    return {"kind": GATE_KIND, "min_score": min_score, "min_gap": min_gap}
