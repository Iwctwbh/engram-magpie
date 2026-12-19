"""AI query planning + bounded rerank hooks (review §12.1/§12.2, P2-2.4).

The engine itself never calls a model. Callers INJECT two hooks:

- ``plan_fn(query) -> dict`` — a structured query plan (entities,
  rewrites, scope/type/time suggestions). The plan can only ADD
  providers over a NARROWER allowance: the ORIGINAL query always stays
  a seed provider over the full hard-filtered set, so a bad plan can
  never hide deterministic hits (§12.1).
- ``rerank_fn(query, items) -> dict`` — a bounded rerank over the
  ALREADY permission-filtered top candidates. It may reorder and drop,
  but locked / user-explicit / disputed items are forced back in, it
  cannot invent ids, and both the mechanical and the AI rank are
  returned (§12.2).

Every failure mode — no hook, timeout on the caller's side, exception,
bad JSON, schema violation — degrades to the deterministic path with a
recorded reason. Model/prompt digests ride the RetrievalTrace params
only, never the SQLite projection.
"""
from __future__ import annotations

from ..domain.events import MEMORY_TYPES
from ..domain.times import parse_ts

# caps make a hostile or runaway plan harmless by construction
_MAX_REWRITES = 5
_MAX_ENTITIES = 6
_MAX_SCOPES = 8
_MAX_TYPES = 6
_MAX_STR = 200
RERANK_MAX_CANDIDATES = 50

_PLAN_KEYS = ("entities", "rewrites", "scopes", "types", "time_range",
              "want_lineage", "planner_meta")


class PlanRejected(ValueError):
    """The planner's output is unusable — the caller degrades."""


def _clean_strings(raw, cap: int) -> list[str]:
    if not isinstance(raw, list):
        raise PlanRejected("expected a list of strings")
    out: list[str] = []
    for item in raw[:cap]:
        if not isinstance(item, str) or not item.strip():
            raise PlanRejected("list items must be non-empty strings")
        out.append(item.strip()[:_MAX_STR])
    return out


def validate_plan(raw) -> dict:
    """Sanitize a raw planner response into a normalized plan, or raise
    PlanRejected. Unknown top-level keys are DROPPED (the model cannot
    smuggle parameters); every kept field is type-checked and capped."""
    if not isinstance(raw, dict):
        raise PlanRejected("plan must be a JSON object")
    plan: dict = {}
    if "entities" in raw:
        plan["entities"] = _clean_strings(raw["entities"], _MAX_ENTITIES)
    if "rewrites" in raw:
        plan["rewrites"] = _clean_strings(raw["rewrites"], _MAX_REWRITES)
    if "scopes" in raw:
        plan["scopes"] = _clean_strings(raw["scopes"], _MAX_SCOPES)
    if "types" in raw:
        types = _clean_strings(raw["types"], _MAX_TYPES)
        unknown = [t for t in types if t not in MEMORY_TYPES]
        if unknown:
            raise PlanRejected(f"unknown memory types: {unknown}")
        plan["types"] = types
    if "time_range" in raw:
        tr = raw["time_range"]
        if not isinstance(tr, dict) \
                or not {"start", "end"} <= set(tr):
            raise PlanRejected("time_range needs start and end")
        try:
            start = parse_ts(tr["start"], field="time_range.start")
            end = parse_ts(tr["end"], field="time_range.end")
        except ValueError as exc:
            raise PlanRejected(f"time_range: {exc}") from exc
        if start > end:
            raise PlanRejected("time_range.start after end")
        plan["time_range"] = {"start": tr["start"], "end": tr["end"]}
    if "want_lineage" in raw:
        if not isinstance(raw["want_lineage"], bool):
            raise PlanRejected("want_lineage must be a boolean")
        plan["want_lineage"] = raw["want_lineage"]
    if "planner_meta" in raw:
        meta = raw["planner_meta"]
        if not isinstance(meta, dict):
            raise PlanRejected("planner_meta must be an object")
        # only these two fields ever ride the trace (§12.2: model/prompt
        # digest enters the trace, never the store)
        plan["planner_meta"] = {
            k: str(meta[k])[:120]
            for k in ("model", "prompt_digest") if k in meta}
    unknown = sorted(set(raw) - set(_PLAN_KEYS))
    plan["_dropped_unknown_keys"] = unknown     # audited, not applied
    return plan


def plan_query(query: str, plan_fn) -> tuple[dict | None, dict]:
    """Run the planner hook defensively. Returns (plan|None, trace block).
    ``plan_fn is None`` is the steady state: no planner configured, the
    deterministic path runs untouched (block says so for the trace)."""
    if plan_fn is None:
        return None, {"used": False, "reason": "not-configured"}
    try:
        plan = validate_plan(plan_fn(query))
    except Exception as exc:  # noqa: BLE001 — ANY planner failure
        return None, {"used": False, "degraded_reason": str(exc)[:200]}
    meta = plan.get("planner_meta") or {}
    return plan, {"used": True,
                  "model": meta.get("model"),
                  "prompt_digest": meta.get("prompt_digest"),
                  "dropped_unknown_keys": plan["_dropped_unknown_keys"]}


def narrowed_allowed(conn, allowed: set[str], plan: dict | None) -> set[str]:
    """The allowance for plan-DERIVED extra providers: the plan's type /
    scope / time suggestions may only INTERSECT the hard-filtered set —
    narrowing, never widening (§12.1: the AI never decides visibility)."""
    if not plan:
        return allowed
    subset = set(allowed)
    if plan.get("types"):
        marks = ",".join("?" for _ in plan["types"])
        subset &= {str(r[0]) for r in conn.execute(
            f"SELECT memory_id FROM memory_nodes"
            f" WHERE type IN ({marks})", tuple(plan["types"]))}
    if plan.get("scopes"):
        marks = ",".join("?" for _ in plan["scopes"])
        subset &= {str(r[0]) for r in conn.execute(
            f"SELECT memory_id FROM memory_nodes"
            f" WHERE scope IN ({marks})", tuple(plan["scopes"]))}
    if plan.get("time_range"):
        tr = plan["time_range"]
        subset &= {str(r[0]) for r in conn.execute(
            "SELECT memory_id FROM memory_nodes"
            " WHERE recorded_at >= ? AND recorded_at <= ?"
            " AND recorded_at IS NOT NULL",
            (tr["start"], tr["end"]))}
    return subset


# ------------------------------------------------------------- rerank

def mandatory_items(rows: dict[str, tuple]) -> set[str]:
    """Ids the reranker may NOT drop (§12.2): locked level, explicit
    user source, and disputed items (conflict sides must stay visible,
    §12.4). ``rows`` maps id -> (level, source, status)."""
    out = set()
    for mid, (level, source, status) in rows.items():
        if level == "locked" or source == "user_explicit" \
                or status == "disputed":
            out.add(mid)
    return out


def apply_rerank(query: str, items: list[dict], rerank_fn,
                 rows: dict[str, tuple]) -> tuple[list[dict], dict]:
    """Bounded rerank over already-filtered fused items.

    ``rows`` maps memory_id -> (level, source, status) for the mandatory
    predicate. Returns (new items, trace block). The output carries BOTH
    ranks (``mechanical_rank`` original, ``ai_rank`` when kept) plus a
    per-item ``ai_reason``; mandatory items dropped by the model are
    forced back in and marked ``ai_forced``."""
    capped = items[:RERANK_MAX_CANDIDATES]
    if rerank_fn is None:
        for rank, item in enumerate(capped, start=1):
            item.setdefault("mechanical_rank", rank)
        return capped, {"used": False, "reason": "not-configured",
                        "candidates": len(capped)}
    ids = [item["memory_id"] for item in capped]
    try:
        raw = rerank_fn(query, capped)
        if not isinstance(raw, dict):
            raise TypeError("rerank response must be an object")
        keep = raw.get("keep")
        reasons = raw.get("reasons") or {}
        if not isinstance(keep, list) or not isinstance(reasons, dict):
            raise TypeError("rerank response needs keep[] and reasons{}")
        known = set(ids)
        if any(not isinstance(k, str) or k not in known for k in keep):
            raise ValueError("keep[] must be known candidate ids")
        if len(set(keep)) != len(keep):
            raise ValueError("keep[] has duplicate ids")
        clean_reasons = {}
        for k, v in reasons.items():
            if isinstance(k, str) and isinstance(v, str) and v.strip():
                clean_reasons[k] = v.strip()[:_MAX_STR]
    except Exception as exc:  # noqa: BLE001 — ANY reranker failure
        for rank, item in enumerate(capped, start=1):
            item.setdefault("mechanical_rank", rank)
        return capped, {"used": False, "degraded_reason": str(exc)[:200],
                        "candidates": len(capped)}

    mandatory = mandatory_items(rows) & set(ids)
    kept_order = [i for i in keep]
    forced_back = sorted(mandatory - set(kept_order),
                         key=lambda i: ids.index(i))
    meta = raw.get("reranker_meta") or {}
    by_id = {item["memory_id"]: item for item in capped}
    for rank, item in enumerate(capped, start=1):
        item["mechanical_rank"] = rank
    out: list[dict] = []
    ai_rank = 0
    for mid in kept_order + forced_back:
        item = by_id.get(mid)
        if item is None:
            continue
        ai_rank += 1
        item["ai_rank"] = ai_rank
        item["ai_kept"] = True
        item["ai_reason"] = clean_reasons.get(mid)
        item["ai_forced"] = mid in forced_back
        out.append(item)
    for item in capped:
        if item.get("ai_kept"):
            continue
        item["ai_kept"] = False
        item["ai_reason"] = clean_reasons.get(item["memory_id"])
        out.append(item)
    return out, {"used": True,
                 "model": str(meta.get("model", ""))[:120] or None,
                 "prompt_digest": str(meta.get("prompt_digest", ""))[:120]
                 or None,
                 "candidates": len(capped),
                 "kept": len(kept_order),
                 "forced_back": forced_back}
