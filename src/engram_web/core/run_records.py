"""Run-record + event-row read helpers — the single source for the
shapes every runs/history/events surface projects.

Three convergences live here (PLAN P6-⑤):

* ``manifest_stats`` — the new/legacy run counter normalizer (moved
  from run_flow, which only consumes it).
* the ``stats``/``metrics`` alias — ``metrics`` is the legacy alias of
  ``stats`` kept for older API clients; every producer must emit both
  keys from ONE computed value, and the helpers below are the only
  writers of that pair.
* the event-row projection — payload parsing, subject resolution, the
  human ``summary`` text, and the SSE ``event_detail`` shared by the
  events endpoint and the live stream (one wording, two views).
"""
from __future__ import annotations

import json
from datetime import datetime


def _number(value):
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _first(*values):
    for value in values:
        value = _number(value)
        if value is not None:
            return value
    return None


def _stage_durations(doc: dict) -> dict[str, float]:
    out: dict[str, float] = {}
    for stage in doc.get("stages") or []:
        if not isinstance(stage, dict):
            continue
        start, end = stage.get("started_at"), stage.get("ended_at")
        if not start or not end:
            continue
        try:
            seconds = (datetime.fromisoformat(end) -
                       datetime.fromisoformat(start)).total_seconds()
        except (TypeError, ValueError):
            continue
        out[str(stage.get("name", "unknown"))] = max(0.0, round(seconds, 3))
    return out


def manifest_stats(doc: dict) -> dict:
    """Normalize new/legacy run counters for the UI and API consumers.

    Missing values stay ``None`` so an old manifest cannot be presented as a
    falsely complete zero run.  ``ai.total`` remains the full candidate
    count; budget outcomes are reported separately.
    """
    inp = doc.get("input") or {}
    cand = doc.get("candidate") or {}
    ai = doc.get("ai") or {}
    publish = doc.get("publish") or {}
    resume = doc.get("resume") or {}
    outcomes = ai.get("outcomes") if isinstance(ai, dict) else {}
    if not isinstance(outcomes, dict):
        outcomes = {}
    elif ai.get("status") == "no-candidates":
        outcomes = {**outcomes, "no-candidates": 0}
    total = _first(ai.get("candidate_total"), ai.get("total"),
                   cand.get("candidate_total"), cand.get("candidate_groups"))
    completed = _first(ai.get("completed"), ai.get("verified_groups"),
                       ai.get("verified"))
    pending = _first(ai.get("pending_total"), ai.get("pending"))
    if pending is None and total is not None and completed is not None:
        pending = max(0, total - completed)
    valid_memories = _first(inp.get("valid_memories"), cand.get("nodes"),
                            cand.get("valid_memories"),
                            (doc.get("rsi") or {}).get("memories"))
    artifacts = _first(ai.get("artifact_count"), ai.get("artifacts_count"))
    if artifacts is None and isinstance(ai.get("artifacts"), list):
        artifacts = len(ai["artifacts"])
    successful = _first(ai.get("successful_calls"),
                        ai.get("successful_responses"))
    failed = _first(ai.get("failed_calls"), ai.get("failed_attempts"),
                    ai.get("failed_groups"))
    # ``calls`` is a transport-attempt metric.  Some old manifests used
    # ``calls`` for successful responses, so request_attempts wins whenever
    # both are present.
    calls = _first(ai.get("request_attempts"), ai.get("calls"))
    source_writes = _first(publish.get("source_ledger_writes"),
                           doc.get("source_ledger_writes"))
    if source_writes is None:
        # New runtime records explicitly moved DeepDream receipts out of the
        # ledger.  A pre-boundary DeepDream manifest with the old event field
        # is known to have one source-ledger write; an older record without a
        # receipt cannot honestly be reconstructed from this manifest alone.
        if (doc.get("task_type") == "deepdream"
                and (doc.get("receipt_source") == "run-record"
                     or (isinstance(doc.get("publish_receipt"), dict)
                         and doc["publish_receipt"].get("source")
                         == "run-record")
                     or publish.get("receipt_source") == "run-record")):
            source_writes = 0
        elif (doc.get("task_type") == "deepdream"
              and doc.get("publish_receipt_event")):
            source_writes = 1
        elif doc.get("task_type") == "dream":
            source_writes = 0
    ai_status = ai.get("status") if isinstance(ai, dict) else None
    resumed = _first(resume.get("restored"), ai.get("restored"),
                     ai.get("resumed"))
    reused = _first(ai.get("reused"), outcomes.get("reused"))
    new_completed = _first(resume.get("new_completed"),
                           ai.get("new_completed"))
    if (new_completed is None and completed is not None
            and (resumed is not None or reused is not None)):
        new_completed = max(0, completed - (resumed or 0) - (reused or 0))
    return {
        "ledger_lines": _first(inp.get("ledger_lines"), doc.get("ledger_lines")),
        "event_count": _first(inp.get("event_count"), doc.get("event_count")),
        "valid_memories": valid_memories,
        "candidate_total": total,
        "candidate_groups": _first(cand.get("candidate_groups"), total),
        "verified": completed,
        "verified_groups": completed,
        "completed": completed,
        "reused": reused,
        "restored": resumed,
        "new_completed": new_completed,
        "pending": pending,
        "pending_total": pending,
        "over_budget": _first(ai.get("over_budget"),
                              outcomes.get("over_budget")),
        "source_ledger_writes": source_writes,
        "artifacts": artifacts,
        "artifact_count": artifacts,
        "calls": calls,
        "request_attempts": _first(ai.get("request_attempts"), calls),
        "successful_calls": successful,
        "successful_responses": successful,
        "failed_calls": failed,
        "failed_attempts": _first(ai.get("failed_attempts"), failed),
        "retries": _first(ai.get("retries"), outcomes.get("retry")),
        "tokens": ai.get("tokens") if isinstance(ai, dict) else None,
        "elapsed_seconds": _first(ai.get("elapsed_seconds"),
                                  doc.get("elapsed_seconds")),
        "stage_durations": _stage_durations(doc),
        "ai_enabled": ai_status not in (None, "disabled"),
        "semantic_adjudication": bool(
            ai_status not in (None, "disabled", "no-candidates") and
            doc.get("mode") not in ("audit-only", "audit")),
        "outcomes": outcomes,
    }


# ------------------------------------------------- stats/metrics alias

def stats_aliases(stats) -> dict:
    """Both legacy keys from one computed value (``None`` passes through
    for runs whose manifest could not be read)."""
    return {"stats": stats, "metrics": stats}


def with_stats(record: dict, doc: dict) -> dict:
    """Producer form: compute once from ``doc``, assign under both keys."""
    stats = manifest_stats(doc)
    record["stats"] = stats
    record["metrics"] = stats
    return record


def ensure_stats(record: dict, doc: dict) -> dict:
    """Backfill form: only when the record lacks a stats dict (archive
    manifests predate the normalized counter block)."""
    if not isinstance(record.get("stats"), dict):
        record["stats"] = manifest_stats(doc)
    if "metrics" not in record:
        record["metrics"] = record["stats"]
    return record


# --------------------------------------------- event-row projection

def receipt_view(receipt: dict, *, path: str) -> dict:
    """Compatibility ``publish_receipt`` block assembled from a
    run-record receipt file.  Tolerates both the live schema
    (receipt_id/recorded_at) and older audit copies (id/ts)."""
    return {
        "schema_version": receipt.get("schema_version"),
        "receipt_id": receipt.get("receipt_id") or receipt.get("id"),
        "kind": receipt.get("kind", "publish_receipt"),
        "actor": receipt.get("actor"),
        "recorded_at": receipt.get("recorded_at") or receipt.get("ts"),
        "payload": receipt.get("payload") or {},
        "source": "run-record",
        "path": path,
    }


def intent_view(intent: dict, *, path: str) -> dict:
    """``publish_intent`` block: the stored document plus its path."""
    return {**intent, "path": path}


def parse_event_payload(payload_json: str) -> dict:
    try:
        return json.loads(payload_json) or {}
    except (ValueError, TypeError):
        return {}


def event_subject(payload: dict):
    """The memory an event touches, across both payload idioms."""
    return payload.get("memory_id") or payload.get("target")


def summarize(kind: str, p: dict) -> str:
    if kind == "memory_upsert":
        return f"upsert {p.get('type', '?')}: {(p.get('text') or '')[:72]}"
    if kind == "supersede":
        return f"supersedes {p.get('target')}"
    if kind in ("recall_receipt", "usage_receipt"):
        return f"+{p.get('delta', 1)} {kind.split('_')[0]}"
    if kind == "adoption_receipt":
        return "adopted (verified)"
    if kind == "edge_upsert":
        return f"{p.get('src')} -{p.get('relation')}-> {p.get('dst')}"
    if kind == "evidence_upsert":
        return f"evidence {p.get('evidence_id')} ({p.get('kind')})"
    if kind == "status_change":
        return f"{p.get('from')} -> {p.get('to')}"
    return kind


def event_detail(ev_id: str, kind: str, ts: str, actor: str | None,
                 payload_json: str) -> dict:
    """SSE-shape event detail shared by the live stream and history."""
    payload = parse_event_payload(payload_json)
    return {
        "event_id": ev_id, "kind": kind, "ts": ts, "actor": actor,
        "memory_id": event_subject(payload),
        "src": payload.get("src"), "dst": payload.get("dst"),
        "evidence_id": payload.get("evidence_id"),
        "text": (payload.get("text") or "")[:80],
    }
