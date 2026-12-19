"""Event reducer: materialize an event SET into SQLite tables (review §8.2).

Decisions implemented here:
- 45 replay is a deterministic function of the event SET (not sequence):
  topological order breaks ties by (ts, id); identical duplicate ids union-merge
- 43/§三 upserts replace rows in place; lifecycle events update state;
  receipts accumulate additively (commutative => order-insensitive)
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from ..domain.codec import canonical_json, event_hash
from ..domain.events import ASSET_CONTENT_DERIVED_FIELDS, validate_payload
from ..domain.ordering import committed_events, topo_sort
from .digest import ledger_fingerprint, state_hash
from .invariants import validate_materialized_state

SCHEMA_PATH = Path(__file__).with_name("schema.sql")

# Projection identity (review §9.4): replay_meta records both. A mismatch
# with a checkpoint or an existing db means "rebuild from the ledger" —
# the SQLite projection is disposable and never migrated in place.
# v3: memory_asset_links (PLAN-file-image-memory r3 §6.2).
SCHEMA_VERSION = 3
# Bump whenever the reducer's OUTPUT changes (new/changed tables, columns,
# hash composition) — not for pure query-side refactors.
# v3: asset_register merge semantics + asset_attach reducer.
PROJECTOR_VERSION = 3

_NODE_COLUMNS = ("memory_id", "type", "scope", "source", "text", "level", "status",
                 "confidence", "importance", "affect", "valid_from", "valid_until",
                 "recorded_at", "sequence", "semantic_key", "last_recalled_at", "recall_count")


def load_schema() -> str:
    return SCHEMA_PATH.read_text(encoding="utf-8")


def _event_subjects(kind: str, p: dict) -> list[tuple[str, str]]:
    """(memory_id, role) pairs an event touches — the v2 materialization
    that replaces payload_json scans (review §9.1)."""
    if kind == "memory_upsert":
        return [(p["memory_id"], "subject")]
    if kind == "supersede":
        return [(p["target"], "target")]
    if kind in ("status_change", "level_change", "recall_receipt",
                "usage_receipt", "adoption_receipt"):
        mid = p.get("memory_id")
        return [(mid, "subject")] if mid else []
    if kind == "edge_upsert":
        return [(p["src"], "src"), (p["dst"], "dst")]
    if kind == "asset_attach":
        return [(p["memory_id"], "subject")]
    return []


def _apply_event(conn: sqlite3.Connection, ev: dict) -> None:
    eid, kind, ts = ev["id"], ev["kind"], ev["ts"]
    p = ev["payload"]
    # shared pure rulebook — the append path calls the same function, so
    # "successfully appended" implies "replayable" (PLAN P0-A)
    validate_payload(ev)
    conn.execute(
        "INSERT OR REPLACE INTO memory_events (event_id, parents_json, kind, ts, actor, payload_hash, payload_json)"
        " VALUES (?,?,?,?,?,?,?)",
        (eid, canonical_json(ev.get("parents", [])), kind, ts,
         ev.get("actor"), event_hash(ev), canonical_json(p)),
    )
    for mid, role in _event_subjects(kind, p):
        conn.execute(
            "INSERT OR REPLACE INTO memory_event_subjects"
            " (event_id, memory_id, role) VALUES (?,?,?)",
            (eid, mid, role))
    if kind == "memory_upsert":
        for ordinal, evidence_id in enumerate(p.get("evidence_ids") or []):
            conn.execute(
                "INSERT OR REPLACE INTO memory_evidence_links"
                " (memory_id, evidence_id, ordinal) VALUES (?,?,?)",
                (p["memory_id"], str(evidence_id), ordinal))
    if kind == "memory_upsert":
        # pure field rules already checked by validate_payload; what remains
        # here is stateful: counter preservation + semantic-key collision
        row = {c: p.get(c) for c in _NODE_COLUMNS}
        # Counters are receipt-derived state: an upsert (correction) never
        # erases accumulated recall/usage/adoption history.
        prev = conn.execute(
            "SELECT recall_count, usage_count, adopted, last_recalled_at"
            " FROM memory_nodes"
            " WHERE memory_id=?", (p["memory_id"],)).fetchone()
        if prev is not None:
            row["recall_count"] = max(int(p.get("recall_count", 0)), prev[0])
            row["usage_count"] = prev[1]
            row["adopted"] = prev[2]
            recalled = [v for v in (row.get("last_recalled_at"), prev[3]) if v]
            row["last_recalled_at"] = max(recalled) if recalled else None
        else:
            row["recall_count"] = int(p.get("recall_count", 0))
        if p["type"] in {"rule", "preference", "procedure"}:
            # Only live holders (active or already disputed) occupy a semantic
            # key; retired memories (superseded/expired/retracted/forgotten)
            # release it, so a supersede-then-replace correction installs
            # cleanly instead of resurrecting the retired row as disputed.
            collision = conn.execute(
                "SELECT memory_id FROM memory_nodes WHERE semantic_key=?"
                " AND type IN ('rule','preference','procedure')"
                " AND status IN ('active','disputed') AND memory_id!=?",
                (p["semantic_key"], p["memory_id"]),
            ).fetchone()
            if collision:
                conn.execute(
                    "UPDATE memory_nodes SET status='disputed' WHERE semantic_key=?"
                    " AND type IN ('rule','preference','procedure')"
                    " AND status IN ('active','disputed')",
                    (p["semantic_key"],),
                )
                row["status"] = "disputed"
        row["payload_json"] = canonical_json(p)
        cols = ",".join(row)
        ph = ",".join("?" for _ in row)
        conn.execute(f"INSERT OR REPLACE INTO memory_nodes ({cols}) VALUES ({ph})", tuple(row.values()))
    elif kind == "edge_upsert":
        # pure relation/endpoint rules already checked by validate_payload
        conn.execute(
            "INSERT OR REPLACE INTO memory_edges (src, dst, relation, weight, confidence, valid_from, valid_until, payload_json)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (p["src"], p["dst"], p["relation"], p.get("weight"), p.get("confidence"),
             p.get("valid_from"), p.get("valid_until"), canonical_json(p)),
        )
    elif kind == "evidence_upsert":
        conn.execute(
            "INSERT OR REPLACE INTO memory_evidence (evidence_id, kind, locator, note, digest, created_at, payload_json)"
            " VALUES (?,?,?,?,?,?,?)",
            (p["evidence_id"], p.get("kind"), p.get("locator"), p.get("note"),
             p.get("digest"), p.get("created_at", ts), canonical_json(p)),
        )
    elif kind == "asset_register":
        # r3 field split (PLAN-file-image-memory §6.1): content-derived
        # fields (byte_size/media_type) must agree across re-registrations
        # of one digest — disagreement is an import defect or a forged
        # event, and replay rejects it. Subjective/device fields
        # (caption/meaning/created_at/source_name/...) merge
        # deterministic last-wins: two devices importing the same file
        # LEGITIMATELY differ there, and a union-merged ledger must stay
        # replayable (there is no repair path once it is not).
        prev = conn.execute(
            "SELECT payload_json FROM memory_assets WHERE digest=?",
            (p["digest"],)).fetchone()
        prev_payload = json.loads(prev[0]) if prev is not None else {}
        for field in ASSET_CONTENT_DERIVED_FIELDS:
            new_v, old_v = p.get(field), prev_payload.get(field)
            if new_v is not None and old_v is not None and new_v != old_v:
                raise ValueError(
                    f"{eid}: asset {p['digest']}: content-derived field"
                    f" {field} conflict ({old_v!r} vs {new_v!r})")
        merged = dict(prev_payload)
        merged.update(p)
        for field in ASSET_CONTENT_DERIVED_FIELDS:
            # backfill: a re-registration without the field keeps the
            # known value instead of silently forgetting it
            if p.get(field) is None and prev_payload.get(field) is not None:
                merged[field] = prev_payload[field]
        conn.execute(
            "INSERT OR REPLACE INTO memory_assets (digest, ref, media_type, caption, meaning, created_at, payload_json)"
            " VALUES (?,?,?,?,?,?,?)",
            (p["digest"], merged.get("ref"), merged.get("media_type"),
             merged.get("caption"), merged.get("meaning"),
             merged.get("created_at") or ts, canonical_json(merged)),
        )
    elif kind == "asset_attach":
        # stateful endpoint rules (same pattern as level_change): the
        # memory and the asset must already exist in materialized state
        _require_memory(conn, p["memory_id"], kind)
        if conn.execute("SELECT 1 FROM memory_assets WHERE digest=?",
                        (p["digest"],)).fetchone() is None:
            raise ValueError(
                f"{eid}: asset_attach: unknown asset {p['digest']!r}")
        conn.execute(
            "INSERT OR REPLACE INTO memory_asset_links"
            " (memory_id, digest, role, ordinal, caption, payload_json)"
            " VALUES (?,?,?,?,?,?)",
            (p["memory_id"], p["digest"], p.get("role", "evidence"),
             p.get("ordinal", 0), p.get("caption"), canonical_json(p)),
        )
    elif kind == "level_change":
        cur = conn.execute("SELECT level FROM memory_nodes WHERE memory_id=?",
                           (p["memory_id"],)).fetchone()
        if cur is None:
            raise ValueError(f"level_change: unknown memory {p['memory_id']!r}")
        if cur[0] != p["from"]:
            raise ValueError(f"level_change: expected from={p['from']!r}, current={cur[0]!r}")
        if cur[0] == "locked" and p["to"] != "locked":
            raise ValueError("level_change: locked memories require negotiated downgrade")
        conn.execute("UPDATE memory_nodes SET level=? WHERE memory_id=?",
                     (p["to"], p["memory_id"]))
    elif kind == "supersede":
        cur = conn.execute("SELECT status FROM memory_nodes WHERE memory_id=?",
                           (p["target"],)).fetchone()
        if cur is None:
            raise ValueError(f"supersede: unknown memory {p['target']!r}")
        conn.execute("UPDATE memory_nodes SET status='superseded' WHERE memory_id=?",
                     (p["target"],))
    elif kind == "status_change":
        target = p.get("memory_id")
        cur = conn.execute("SELECT status FROM memory_nodes WHERE memory_id=?",
                           (target,)).fetchone()
        if cur is None:
            raise ValueError(f"status_change: unknown memory {target!r}")
        if cur[0] != p["from"]:
            raise ValueError(
                f"status_change: expected from={p['from']!r}, current={cur[0]!r}"
            )
        conn.execute("UPDATE memory_nodes SET status=? WHERE memory_id=?",
                     (p["to"], target))
    elif kind == "recall_receipt":
        _require_memory(conn, p.get("memory_id"), kind)
        conn.execute(
            "UPDATE memory_nodes SET recall_count=recall_count+?,"
            " last_recalled_at=MAX(COALESCE(last_recalled_at,''),?) WHERE memory_id=?",
            (p.get("delta", 1), ts, p["memory_id"]),
        )
    elif kind == "usage_receipt":
        _require_memory(conn, p["memory_id"], kind)
        conn.execute(
            "UPDATE memory_nodes SET usage_count=usage_count+? WHERE memory_id=?",
            (p.get("delta", 1), p["memory_id"]),
        )
    elif kind == "adoption_receipt":
        # verified adoption: reinforcement flag, capped at 1 (no stacking)
        _require_memory(conn, p["memory_id"], kind)
        conn.execute("UPDATE memory_nodes SET adopted=1 WHERE memory_id=?",
                     (p["memory_id"],))
    # Explicit journal-only kinds intentionally stop here.


def _require_memory(conn: sqlite3.Connection, memory_id, kind: str) -> None:
    row = conn.execute("SELECT 1 FROM memory_nodes WHERE memory_id=?",
                       (memory_id,)).fetchone()
    if row is None:
        raise ValueError(f"{kind}: unknown memory {memory_id!r}")


def rebuild_fts(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM memory_fts")
    conn.execute("INSERT INTO memory_fts (text, memory_id) SELECT text, memory_id"
                 " FROM memory_nodes WHERE status IN ('active','disputed')")


def materialize_events(events: list[dict], conn: sqlite3.Connection,
                       locations: list[tuple] | None = None
                       ) -> dict[str, str]:
    """Materialize an event SET into a fresh connection: envelope hash
    check, topo order, apply, cross-row invariants, meta rows.

    ``locations`` — optional parallel list of ``(chunk, line, byte_offset)``
    triples (from ledger.iter_ledger_entries, same order as ``events``) —
    populates ledger_locations for point reads (review §13.3).

    Batch protocol (§4.3 方案 B): only COMMITTED events materialize —
    members of an unverified batch (crash orphan, torn marker, digest
    drift) are dropped here, so a crash mid-batch never surfaces a
    half-applied semantic unit. Ledgers without markers are untouched
    (every unclaimed event is committed by definition)."""
    raw = list(events)
    committed, uncommitted = committed_events(raw)
    if locations is not None:
        if len(locations) != len(raw):
            raise ValueError("locations list must parallel the events list")
        dropped = {id(ev) for ev in uncommitted}
        pairs = [(ev, loc) for ev, loc in zip(raw, locations)
                 if id(ev) not in dropped]
        events = [ev for ev, _ in pairs]
        locations = [loc for _, loc in pairs]
    else:
        events = committed
    for ev in events:
        stored = ev.get("hash")
        if stored is not None and stored != event_hash(ev):
            raise ValueError(f"{ev['id']}: envelope hash mismatch")
    ordered = topo_sort(events)
    conn.executescript(load_schema())
    if locations is not None:
        # first occurrence in scan order wins — deterministic even with
        # union-merge duplicate lines, unlike a topo-order INSERT OR REPLACE
        by_id: dict[str, dict] = {}
        for ev, (chunk, line, offset) in zip(events, locations):
            by_id.setdefault(ev["id"], (chunk, line, offset))
        conn.executemany(
            "INSERT OR IGNORE INTO ledger_locations"
            " (event_id, chunk, line, byte_offset) VALUES (?,?,?,?)",
            [(eid, chunk, line, offset)
             for eid, (chunk, line, offset) in sorted(by_id.items())])
    for ev in ordered:
        _apply_event(conn, ev)
    validate_materialized_state(conn)
    rebuild_fts(conn)
    digest = state_hash(conn)
    # event_count excludes batch_commit markers: they are protocol
    # bookkeeping, not logical events (checkpoints and the incremental
    # path use the same basis)
    business = [ev for ev in ordered if ev["kind"] != "batch_commit"]
    conn.execute("INSERT OR REPLACE INTO replay_meta VALUES ('state_hash', ?)", (digest,))
    conn.execute("INSERT OR REPLACE INTO replay_meta VALUES ('event_count', ?)", (str(len(business)),))
    conn.execute("INSERT OR REPLACE INTO replay_meta VALUES ('ledger_fingerprint', ?)",
                 (ledger_fingerprint(events),))
    conn.execute("INSERT OR REPLACE INTO replay_meta VALUES ('schema_version', ?)",
                 (str(SCHEMA_VERSION),))
    conn.execute("INSERT OR REPLACE INTO replay_meta VALUES ('projector_version', ?)",
                 (str(PROJECTOR_VERSION),))
    conn.commit()
    return dict(conn.execute("SELECT key, value FROM replay_meta").fetchall())


def materialize_entries(entries, conn: sqlite3.Connection) -> dict[str, str]:
    """Materialize from ``(event, chunk, line, byte_offset)`` entries —
    the location-aware path used by ledger replay."""
    entries = list(entries)
    return materialize_events([e[0] for e in entries], conn,
                              locations=[e[1:] for e in entries])


# Compatibility for callers that used the pre-public-API private seam.
_materialize_events = materialize_events
