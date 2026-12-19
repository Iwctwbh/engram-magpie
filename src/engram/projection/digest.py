"""Logical state identity: state hash + ledger fingerprint (review §9.4).

Logical state identity (review §9.4): memory_fts is EXCLUDED — it is a
derived index whose bytes depend on the SQLite version/tokenizer, and a
library upgrade must not flip state identity or mark Dream packages
stale for zero logical change. ledger_locations is likewise excluded:
physical provenance is machine-local, rebuilt by replay. The v2 tables
ARE logical state — deterministic functions of the event set — and so is
memory_asset_links (r3): an EMPTY link table contributes zero bytes, so
ledgers without asset_attach events keep their exact pre-r3 hash.
"""
from __future__ import annotations

import hashlib
import sqlite3

from ..domain.codec import event_hash

_DUMP_TABLES = ("memory_nodes", "memory_edges", "memory_events",
                "memory_evidence", "memory_assets", "memory_asset_links",
                "memory_event_subjects", "memory_evidence_links")


def state_hash(conn: sqlite3.Connection) -> str:
    """Order-independent digest over the logical state (sorted row reprs)."""
    return state_hash_rows(conn.execute(f"SELECT * FROM {table}").fetchall()
                           for table in _DUMP_TABLES)


def state_hash_rows(table_rows) -> str:
    """Hash already-read table rows in ``_DUMP_TABLES`` order.

    Query snapshots need NOT INDEXED reads before rebuilding trusted query
    structures. Sharing this byte contract avoids a second table scan and
    keeps their proof identical to replay and incremental maintenance.
    """
    h = hashlib.sha256()
    for rows in table_rows:
        for key in sorted(repr(r) for r in rows):
            h.update(key.encode("utf-8"))
            h.update(b"\x1f")
    return "sha256:" + h.hexdigest()


def fingerprint_of_members(members: set[tuple[str, str]]) -> str:
    """Fingerprint of an event set given as (id, event_hash) pairs —
    the incremental path combines checkpoint members with a delta
    without re-scanning old chunks."""
    h = hashlib.sha256()
    for eid, eh in sorted(members):
        h.update(f"{eid}:{eh}".encode())
        h.update(b"\x1f")
    return "sha256:" + h.hexdigest()


def ledger_fingerprint(events: list[dict]) -> str:
    # Replay is defined over an event SET. Identical duplicate lines can
    # legitimately appear after a git union merge and must not perturb the
    # cache/SSE identity of the logical ledger.
    return fingerprint_of_members(
        {(ev["id"], event_hash(ev)) for ev in events})
