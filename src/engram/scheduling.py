"""Read-only Dream scheduling facts; no model calls or automatic writes."""

import json
from datetime import UTC, datetime
from pathlib import Path

from .domain.events import MATERIALIZED_EVENT_KINDS
from .l2_contract import digest
from .package import hot_view, package_state, snapshot_from_meta
from .paths import packages_dir
from .replay import replay

# Candidate meaning depends on these materialized state changes.  Receipt
# counters and usage observations stay useful for RSI scheduling, but they
# are deliberately outside the Dream package identity.
SEMANTIC_INPUT_KINDS = frozenset({
    "memory_upsert", "edge_upsert", "evidence_upsert",
    "level_change", "supersede", "status_change",
})


def semantic_input_events(conn):
    """Return event IDs that can change candidate meaning."""
    return [
        row[0]
        for row in conn.execute(
            "SELECT event_id, kind FROM memory_events ORDER BY event_id")
        if row[1] in SEMANTIC_INPUT_KINDS
    ]


def input_events(conn):
    return [
        r[0]
        for r in conn.execute("SELECT event_id, kind FROM memory_events ORDER BY event_id")
        if r[1] in MATERIALIZED_EVENT_KINDS
    ]


def check(ledger_dir, derived_root=None, *, as_of=None, min_changes=1):
    if type(min_changes) is not int or min_changes < 1:
        raise ValueError("min_changes must be a positive integer")
    as_of = as_of or datetime.now(UTC)
    if as_of.tzinfo is None:
        raise ValueError("as_of must include timezone")
    conn, meta = replay(Path(ledger_dir))
    try:
        snap = snapshot_from_meta(conn, meta)
        pkg, state, reason = package_state(Path(ledger_dir), derived_root, snap)
        pointer = packages_dir(Path(ledger_dir), derived_root) / "current.json"
        pointer_doc = {}
        try:
            pointer_doc = json.loads(pointer.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            pointer_doc = {}
        provenance = pointer_doc.get("provenance") \
            if isinstance(pointer_doc, dict) else {}
        if pkg and pkg.get("schema_version") == 3:
            known = (provenance.get("semantic_input_event_ids")
                     if isinstance(provenance, dict) else None)
            current_inputs = semantic_input_events(conn)
        else:
            known = pkg.get("input_event_ids") if pkg else None
            current_inputs = input_events(conn)
        if not isinstance(known, list):
            known = None
        changed = set(current_inputs) - set(known) if known is not None else None
        removed = set(known) - set(current_inputs) if known is not None else set()
        affected = set()
        new_conflicts = 0
        if changed is not None:
            for eid, kind, payload in conn.execute("SELECT event_id,kind,payload_json FROM memory_events"):
                if eid in changed:
                    p = json.loads(payload)
                    if (kind == 'edge_upsert' and p.get('relation') == 'contradicts') or (
                        kind in ('memory_upsert', 'status_change') and
                        p.get('status', p.get('to')) == 'disputed'
                    ):
                        new_conflicts += 1
                    affected.update(
                        p[k]
                        for k in ("memory_id", "target", "src", "dst")
                        if isinstance(p.get(k), str)
                    )
        hot = hot_view(pkg, snap) if pkg else []
        if state in ("missing", "stale"):
            due = "due"
        elif state == "corrupt":
            due = "unknown"
        elif changed is None:
            due = "due" if len(hot) >= min_changes else "unknown"
            reason = "legacy baseline lacks input event identities"
        else:
            due = "due" if len(changed) + len(removed) >= min_changes else "not-due"
            reason = (
                "materialized inputs changed"
                if changed or removed
                else "unchanged inputs; backlog alone does not trigger"
            )
        synthesized = {
            r[0]
            for r in conn.execute("SELECT memory_id FROM memory_nodes WHERE source='ai_judgment'")
        }
        watched = {mid for pair in (pkg or {}).get("watchlist", []) for mid in pair["members"]}
        age = max(0.0, as_of.timestamp() - pointer.stat().st_mtime) if pointer.exists() else None
        return {
            "status": due,
            "reason": reason,
            "as_of": as_of.isoformat(),
            "package_status": state,
            "package": pkg.get("id") if pkg else None,
            "new_materialized_events": len(changed) if changed is not None else None,
            "new_explicit_conflict_events": new_conflicts if changed is not None else None,
            "removed_materialized_events": len(removed) if known is not None else None,
            "affected_memories": len(affected) if changed is not None else None,
            "hot_memories": len(hot),
            "watchlist_backlog": len(pkg.get("watchlist", [])) if pkg else None,
            "publication_age_seconds": age,
            "age_source": "local current.json mtime; not ledger truth",
            "min_changes": min_changes,
            "reflection_audit": {
                "synthesized_memories": len(synthesized),
                "synthesized_on_watchlist": sorted(synthesized & watched),
                "superseded_syntheses": [
                    r[0]
                    for r in conn.execute(
                        "SELECT memory_id FROM memory_nodes WHERE source='ai_judgment' AND status='superseded' ORDER BY memory_id"
                    )
                ],
                "note": "Repeated synthesis is not independent evidence.",
            },
            "notification_key": digest(
                {
                    "package": pkg.get("id") if pkg else None,
                    "inputs": current_inputs,
                    "package_status": state,
                }
            ),
        }
    finally:
        conn.close()
