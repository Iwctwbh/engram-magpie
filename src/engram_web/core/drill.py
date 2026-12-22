"""Drill-down assembly: the "peel the silk" payload (L0-L4).

L0 memory -> L1 evidence -> L2 receipts -> L3 lineage -> L4 storage truth:
the SQLite projection rows and the raw JSONL ledger lines, each with its
provenance so the UI can label derived-vs-truth explicitly.
"""
from __future__ import annotations

import json
from pathlib import Path

from engram.query import scoring
from engram.query.lineage import active_descendants, lineage_ancestry

RECEIPT_KINDS = ("recall_receipt", "usage_receipt", "adoption_receipt")
_MAX_RAW = 400


def _table(conn, name: str, where: str, args: tuple) -> dict:
    cols = [r[1] for r in conn.execute(f"PRAGMA table_info({name})")]
    rows = conn.execute(
        f"SELECT {', '.join(cols)} FROM {name} WHERE {where}", args
    ).fetchall()
    return {
        "table": name,
        "columns": cols,
        "rows": [[None if v is None else
                  (v[:_MAX_RAW] + "…" if isinstance(v, str) and len(v) > _MAX_RAW
                   else v) for v in row] for row in rows],
    }


def drill(snap, memory_id: str, ledger_dir: Path) -> dict | None:
    row = snap.conn.execute(
        "SELECT memory_id FROM memory_nodes WHERE memory_id=?",
        (memory_id,)).fetchone()
    if row is None:
        return None
    node = snap.all_nodes_by_id.get(memory_id)
    if node is None:
        return None

    # L1 evidence — v2 evidence-links index (schema v2, review §9.2):
    # ordinal preserved, one indexed query instead of payload parsing
    evidence_ids = [str(r[0]) for r in snap.conn.execute(
        "SELECT evidence_id FROM memory_evidence_links"
        " WHERE memory_id=? ORDER BY ordinal", (memory_id,))]
    evidence = []
    if evidence_ids:
        marks = ",".join("?" for _ in evidence_ids)
        for erow in snap.conn.execute(
                f"SELECT evidence_id, kind, locator, note, created_at"
                f" FROM memory_evidence WHERE evidence_id IN ({marks})"
                f" ORDER BY evidence_id", tuple(evidence_ids)):
            evidence.append({"evidence_id": erow[0], "kind": erow[1],
                             "locator": erow[2], "note": erow[3],
                             "created_at": erow[4]})

    # L2 receipts + any event touching this memory — v2 subjects index
    # (schema v2, review §9.1) replaces the full memory_events scan with
    # an indexed EXISTS filter; payloads parse only for touching rows
    touching: list[dict] = []
    for ev_id, kind, ts, actor, payload_json in snap.conn.execute(
            "SELECT event_id, kind, ts, actor, payload_json"
            " FROM memory_events e WHERE EXISTS (SELECT 1 FROM"
            " memory_event_subjects s WHERE s.event_id = e.event_id"
            " AND s.memory_id = ?) ORDER BY ts, event_id", (memory_id,)):
        try:
            payload = json.loads(payload_json) or {}
        except (ValueError, TypeError):
            continue
        touching.append({"event_id": ev_id, "kind": kind, "ts": ts,
                         "actor": actor, "payload": payload})
    receipts = [e for e in touching if e["kind"] in RECEIPT_KINDS]

    # L3 lineage: branching-aware (P1-1.5, review §10.3). Older side via
    # lineage_ancestry (BFS, capped); forward side via
    # active_descendants — "who is the current version?" returns
    # EVERY recallable leaf with an outcome verdict (converged / conflict
    # / retired / cycle), never an arbitrary traversal pick.
    lineage = [dict(node, relation="self")]
    for older in lineage_ancestry(snap.conn, memory_id, limit=6):
        entry = _lineage_entry(snap, older["memory_id"], "predecessor")
        lineage.insert(0, entry)
    descendants = active_descendants(snap.conn, memory_id)
    for leaf in descendants["leaves"][:8]:
        entry = _lineage_entry(snap, leaf["memory_id"], "successor")
        entry["leaf_status"] = leaf["status"]
        entry["path"] = leaf["path"]        # hop chain root -> leaf
        lineage.append(entry)

    # L4a SQLite projection rows (derived, rebuildable) — the events table
    # filters through the subjects index, not payload_json LIKE (schema v2)
    ev_where = (f"evidence_id IN ({','.join('?' for _ in evidence_ids)})"
                if evidence_ids else "1=0")
    sqlite_view = {
        "note": "derived projection — rebuildable from the ledger by replay",
        "tables": [
            _table(snap.conn, "memory_nodes", "memory_id=?", (memory_id,)),
            _table(snap.conn, "memory_edges",
                   "src=? OR dst=?", (memory_id, memory_id)),
            _table(snap.conn, "memory_events",
                   "event_id IN (SELECT event_id FROM"
                   " memory_event_subjects WHERE memory_id=?)", (memory_id,)),
            _table(snap.conn, "memory_evidence", ev_where,
                   tuple(evidence_ids)),
        ],
    }

    # L4b raw ledger lines (the truth) — point reads at recorded byte
    # offsets (schema v2 ledger_locations, review §13.3) instead of a full
    # scan of every chunk with substring matching (which could false-hit)
    related = {l["id"] for l in lineage} - {memory_id}
    for l in lineage:
        related.update(h["memory_id"] for h in l.get("path", ()))
    wanted = {memory_id} | related
    marks = ",".join("?" for _ in wanted)
    loc_rows = snap.conn.execute(
        f"SELECT event_id, chunk, line, byte_offset FROM ledger_locations"
        f" WHERE event_id IN (SELECT event_id FROM memory_event_subjects"
        f" WHERE memory_id IN ({marks})) ORDER BY chunk, line",
        tuple(sorted(wanted))).fetchall()
    # Gateway turn text belongs to the audit trail, never to the recallable text.
    # Resolve explicit source ids only, never search the entire conversation by substring.
    sources = {eid for ev in touching if ev["kind"] == "memory_upsert"
               and isinstance(ev["payload"].get("source_event_ids"), list)
               for eid in ev["payload"]["source_event_ids"] if isinstance(eid, str)}
    if sources:
        loc_rows.extend(snap.conn.execute("""
            SELECT l.event_id,l.chunk,l.line,l.byte_offset FROM ledger_locations l
            JOIN memory_events e USING(event_id) WHERE e.kind='session_note' AND e.actor='engram-capture'
            AND e.event_id IN (SELECT value FROM json_each(?))""", (json.dumps(sorted(sources)),)).fetchall())
    per_chunk: dict[str, list] = {}
    for ev_id, chunk, line, offset in loc_rows:
        per_chunk.setdefault(chunk, []).append((ev_id, line, offset))
    counts = dict(snap.conn.execute(
        "SELECT chunk, count(*) FROM ledger_locations GROUP BY chunk"))
    chunks = []
    for chunk in sorted(per_chunk):
        lines = []
        with (Path(ledger_dir) / chunk).open("rb") as fh:
            for ev_id, line, offset in sorted(per_chunk[chunk],
                                              key=lambda t: t[1]):
                fh.seek(offset)
                raw_bytes = fh.readline()
                raw = raw_bytes.decode("utf-8", errors="replace").strip()
                try:
                    ev = json.loads(raw)
                    ev_kind = ev.get("kind")
                except ValueError:
                    ev_kind = None
                subj = snap.conn.execute(
                    "SELECT memory_id FROM memory_event_subjects"
                    " WHERE event_id=? AND memory_id IN"
                    f" ({','.join('?' for _ in wanted)})",
                    (ev_id, *sorted(wanted))).fetchall()
                hit_ids = {m for (m,) in subj if m == memory_id}
                rel_ids = {m for (m,) in subj} - hit_ids
                lines.append({"n": line, "event_id": ev_id, "kind": ev_kind,
                              "raw": raw,
                              "hit": bool(hit_ids) or ev_id in sources, "related": bool(rel_ids)})
        chunks.append({"file": chunk, "total_lines": counts.get(chunk, 0),
                       "lines": lines})

    score = None
    try:
        score = scoring.score_memory(snap.conn, memory_id,
                                     scoring.normalize_as_of(
                                         snap.built_at))
    except ValueError:
        pass

    return {
        "memory": node,
        "score": score,
        "evidence": evidence,
        "receipts": receipts,
        "events": touching,
        "lineage": lineage,
        "lineage_outcome": descendants["outcome"],
        "lineage_recallable": descendants["recallable"],
        "sqlite": sqlite_view,
        "ledger": {
            "note": "append-only JSONL — the only source of truth",
            "chunks": chunks,
        },
        "meta": {"fingerprint": snap.fingerprint,
                 "state_hash": snap.state_hash,
                 "built_at": snap.built_at},
    }


def _lineage_entry(snap, mid: str, relation: str) -> dict:
    n = snap.all_nodes_by_id.get(mid)
    base = {"id": mid, "relation": relation}
    if n:
        base.update({"text": n["text"], "status": n["status"],
                     "type": n["type"], "recorded_at": n["recorded_at"]})
    return base
