"""Read-only candidate impact, using the writer's idempotency and reducer.

The report describes a single observed ledger snapshot, not a reservation or
approval. Submission still revalidates the live state and the write budget.
No persistent projection, queue, budget, or ledger file is created here.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from .. import ledger
from ..domain.ordering import committed_events, dangling_parents, purged_ids_from, topo_sort
from ..projection.invariants import validate_materialized_state
from ..projection.projector import _apply_event, materialize_events
from .candidates import prepare_candidates, split_known


def _nodes(conn: sqlite3.Connection) -> dict[str, dict]:
    cursor = conn.execute("SELECT * FROM memory_nodes ORDER BY memory_id")
    columns = [column[0] for column in cursor.description]
    nodes = {}
    for values in cursor:
        row = dict(zip(columns, values))
        payload = json.loads(row.pop("payload_json"))
        payload.pop("batch_id", None)  # writer bookkeeping is not content
        row["payload"] = payload
        nodes[row["memory_id"]] = row
    return nodes


def _summary(row: dict | None) -> dict | None:
    if row is None:
        return None
    return {key: row[key] for key in ("type", "scope", "status", "level")}


def _can_apply_delta(committed: list[dict], proposed: list[dict]) -> bool:
    """Prove that reducing only the new suffix matches a complete replay.

    Compare actual shared topological orders, not timestamps or an assumed
    append order. Orphans are absent from ``committed``. In normal previews
    every new event descends from all committed heads and its predecessor,
    so even a past/future timestamp cannot move it ahead of the covered state.
    """
    try:
        before = [event["id"] for event in topo_sort(committed)]
        after = [event["id"] for event in topo_sort(committed + proposed)]
    except (TypeError, ValueError):
        return False  # full materialization remains the error oracle
    return after == before + [event["id"] for event in proposed]


def preview(ledger_dir: str | Path, candidates: list[dict], *,
            actor: str = "ai", as_of: str | None = None) -> dict:
    """Validate the proposed final state and describe node changes.

    The source is fully materialized once. A proven new suffix runs the same
    event reducer and final invariants in that throwaway connection; unproven
    ordering falls back to full materialization. No collision or lifecycle
    rules are copied. Candidate events are parent-chained after committed
    heads just as the trusted writer does. Only the final atomic state is
    compared: temporary conflicts resolved later in the batch are not reported
    as final conflicts. ``as_of`` pins synthetic envelope time for tests.
    """
    intents, _ = prepare_candidates(candidates)
    events = list(ledger.scan_events(Path(ledger_dir)))
    fresh, duplicates = split_known(intents, events)
    timestamp = as_of or ledger.utc_now_iso()
    committed = committed_events(events)[0]
    parents = ledger.heads_from_events(committed)
    proposed = []
    for intent in fresh:
        event = {"id": intent["event_id"], "kind": intent["kind"],
                 "parents": parents, "ts": timestamp, "actor": actor,
                 "payload": intent["payload"]}
        proposed.append(event)
        parents = [event["id"]]

    combined = events + proposed
    missing = dangling_parents(combined, purged_ids_from(combined))
    if missing:
        eid, parent = missing[0]
        raise ValueError(f"candidate preview rejected: {eid}: dangling parent {parent!r}")

    before_conn = sqlite3.connect(":memory:")
    fallback_conn = None
    try:
        meta = materialize_events(events, before_conn)
        before, after, direct = {}, {}, set()
        if proposed:
            before = _nodes(before_conn)
            if _can_apply_delta(committed, proposed):
                for event in proposed:
                    _apply_event(before_conn, event)
                validate_materialized_state(before_conn)
                after_conn = before_conn
            else:
                fallback_conn = sqlite3.connect(":memory:")
                materialize_events(combined, fallback_conn)
                after_conn = fallback_conn
            # The after state is used only for node impact, never FTS, scores
            # or a published state hash. The returned snapshot is the source
            # meta captured BEFORE the temporary delta above.
            after = _nodes(after_conn)
            # Event subjects come from the reducer, not a parallel mapping.
            fresh_ids = {item["event_id"] for item in fresh}
            direct = {mid for eid, mid in after_conn.execute(
                "SELECT event_id, memory_id FROM memory_event_subjects")
                if eid in fresh_ids}
    except sqlite3.Error as exc:
        raise ValueError(f"candidate preview rejected: {exc}") from exc
    finally:
        before_conn.close()
        if fallback_conn is not None:
            fallback_conn.close()

    changes = []
    for mid in sorted(set(before) | set(after)):
        old, new = before.get(mid), after.get(mid)
        if old == new:
            continue
        fields = (sorted(key for key in set(old) | set(new)
                         if old.get(key) != new.get(key))
                  if old is not None and new is not None else [])
        changes.append({
            "memory_id": mid,
            "change": "created" if old is None else "updated",
            "direct": mid in direct,
            "before": _summary(old), "after": _summary(new),
            "changed_fields": fields,
            "text_changed": old is not None and old["text"] != new["text"],
        })
    status_changes = [item for item in changes if item["before"] is not None
                      and item["before"]["status"] != item["after"]["status"]]
    return {
        "schema": "candidate-impact/1", "advisory": True,
        "as_of": timestamp,
        "snapshot": {key: meta[key] for key in
                     ("state_hash", "ledger_fingerprint", "event_count")},
        "budget_checked": False,
        "note": "Snapshot preview only; submit rechecks live state and write budget.",
        "would_append": [item["event_id"] for item in fresh],
        "duplicate": duplicates,
        "counts": {
            "created": sum(item["change"] == "created" for item in changes),
            "updated": sum(item["change"] == "updated" for item in changes),
            "indirectly_changed": sum(not item["direct"] for item in changes),
            "status_changed": len(status_changes),
            "left_recallable": sum(item["before"]["status"] in ("active", "disputed")
                                   and item["after"]["status"] not in ("active", "disputed")
                                   for item in status_changes),
            "became_disputed": sum(item["after"]["status"] == "disputed"
                                   and (item["before"] is None
                                        or item["before"]["status"] != "disputed")
                                   for item in changes),
        },
        "memory_changes": changes,
    }
