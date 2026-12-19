"""Disposable read snapshots for search, recall and Memory consumers.

A current checkpoint can save reducer work, but never supplies query schema,
indexes or FTS. Verified logical rows are imported into a fresh in-memory
schema; physical ledger locations are intentionally absent. Audit/verification
and raw-line readers must continue using full replay.

This preserves checkpoint's local-cache trust model, not an authentication
claim against an attacker coordinating changes to both cache and checkpoint.
No persistent cache is created, refreshed or repaired by this reader.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from . import paths
from .domain.ordering import topo_sort
from .projection import checkpoint
from .projection.digest import _DUMP_TABLES, state_hash_rows
from .projection.invariants import validate_materialized_state
from .projection.projector import load_schema, rebuild_fts
from .replay import replay


def _schema_matches(source, fresh, table: str) -> bool:
    """Only known ordinary tables may provide rows; views cannot stand in."""
    sql = "SELECT type, sql FROM sqlite_schema WHERE name=?"
    actual = source.execute(sql, (table,)).fetchone()
    expected = fresh.execute(sql, (table,)).fetchone()
    if actual != expected or actual is None or actual[0] != "table":
        return False
    return source.execute(f"PRAGMA table_info({table})").fetchall() == \
        fresh.execute(f"PRAGMA table_info({table})").fetchall()


def _node_order(rows: dict[str, list[tuple]], fresh) -> list[tuple]:
    """Restore genesis insertion order, including same-ID replacements.

    ``recall`` preserves historical rank-only ties. Cached physical rowids
    are not hashed, so their order must not influence the freshly built FTS.
    Topological event order is already a shared pure domain operation.
    """
    columns = [row[1] for row in fresh.execute("PRAGMA table_info(memory_events)")]
    events = []
    for values in rows["memory_events"]:
        row = dict(zip(columns, values))
        events.append({"id": row["event_id"], "parents": json.loads(row["parents_json"]),
                       "ts": row["ts"], "kind": row["kind"],
                       "memory_id": json.loads(row["payload_json"])["memory_id"]
                       if row["kind"] == "memory_upsert" else None})
    positions = {event["memory_id"]: index for index, event in enumerate(topo_sort(events))
                 if event["kind"] == "memory_upsert"}
    return sorted(rows["memory_nodes"], key=lambda row: positions[row[0]])


def _current(ledger_dir: Path, proof: dict) -> bool:
    return checkpoint.validate_prefixes(ledger_dir, proof) and \
        checkpoint.covers_ledger(ledger_dir, proof)


def _cached_snapshot(ledger_dir: Path, db_path: Path):
    # load_checkpoint owns the supported proof format/version. A legacy or
    # incomplete proof must be rejected there, never upgraded by a reader.
    proof = checkpoint.load_checkpoint(db_path)
    if proof is None or not _current(ledger_dir, proof):
        return None
    raw = db_path.read_bytes()
    # A serialized WAL main file may omit committed WAL pages. Only the
    # writer's standalone rollback-journal images are eligible for reuse.
    if not raw.startswith(b"SQLite format 3\0") or raw[18:20] != b"\x01\x01":
        return None
    source = sqlite3.connect(":memory:")
    fresh = sqlite3.connect(":memory:")
    keep = False
    try:
        source.deserialize(raw)
        source.execute("PRAGMA query_only=ON")
        fresh.executescript(load_schema())
        if not all(_schema_matches(source, fresh, table)
                   for table in (*_DUMP_TABLES, "replay_meta")):
            return None
        meta = dict(source.execute("SELECT key,value FROM replay_meta NOT INDEXED"))
        if any(meta.get(key) != str(proof.get(key)) for key in (
                "schema_version", "projector_version", "event_count",
                "ledger_fingerprint", "state_hash")):
            return None
        rows = {table: source.execute(f"SELECT * FROM {table} NOT INDEXED").fetchall()
                for table in _DUMP_TABLES}
        logical_hash = state_hash_rows(rows[table] for table in _DUMP_TABLES)
        if not checkpoint.projection_binding_valid(
                proof, meta, logical_hash,
                ((row[0], row[1], row[2], row[5]) for row in rows["memory_events"])):
            return None
        rows["memory_nodes"] = _node_order(rows, fresh)
        for table, values in rows.items():
            if values:
                marks = ",".join("?" for _ in values[0])
                fresh.executemany(f"INSERT INTO {table} VALUES ({marks})", values)
        fresh.executemany("INSERT INTO replay_meta VALUES (?,?)", meta.items())
        validate_materialized_state(fresh)
        rebuild_fts(fresh)
        fresh.commit()
        # A writer may replace cache generations while we read, or append /
        # purge ledger bytes while we verify the copied logical rows.
        if not _current(ledger_dir, proof):
            return None
        fresh.execute("PRAGMA query_only=ON")
        keep = True
        return fresh, meta
    finally:
        source.close()
        if not keep:
            fresh.close()


def read_snapshot(ledger_dir: str | Path, *, derived_root=None,
                  diagnostics: dict | None = None):
    """Return an owned read-only memory connection and canonical replay meta.

    Caller closes the connection. Missing/unprovable caches fall back to
    genesis replay without persistent writes. ``diagnostics`` is optional
    benchmark instrumentation and never enters the agent's memory output.
    """
    ledger_dir = Path(ledger_dir)
    result = None
    if hasattr(sqlite3.Connection, "deserialize"):
        try:
            result = _cached_snapshot(ledger_dir, paths.db_path(ledger_dir, derived_root))
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, IndexError):
            # Cache failures must neither change authority nor break a read.
            # Errors from the authoritative fallback below still propagate.
            result = None
    reused = result is not None
    if result is None:
        result = replay(ledger_dir)
        result[0].execute("PRAGMA query_only=ON")
    if diagnostics is not None:
        diagnostics["projection_source"] = "checkpoint" if reused else "replay"
    return result
