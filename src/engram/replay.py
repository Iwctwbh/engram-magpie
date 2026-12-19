"""Replay application use case (review §8.2).

The heavy pieces live in their own layers:

- ``engram.domain.ordering``  — topo_sort / dangling_parents
- ``engram.projection.projector`` — event reducer + schema
- ``engram.projection.invariants`` — cross-row checks
- ``engram.projection.digest`` — state hash / fingerprints
- ``engram.projection.checkpoint`` — incremental cursor

What remains here is the USE CASE layer: preflight-append (P0-A) and
``replay()`` (genesis full replay with layered incremental first, §6.3).
"""
from __future__ import annotations

import os
import sqlite3
import tempfile
from pathlib import Path

from .domain.ordering import dangling_parents
from .ledger import iter_ledger_entries
from .paths import atomic_replace
from .projection.projector import materialize_entries, materialize_events

__all__ = ["preflight_append", "replay"]


def preflight_append(existing_events: list[dict], new_events: list[dict],
                     external_parents: frozenset[str] = frozenset()) -> None:
    """PLAN P0-A: fully replay existing ∪ new in memory BEFORE any byte
    hits disk. If this passes, the on-disk ledger after the append is
    guaranteed to replay cleanly. Cost: one full replay per batch — the
    accepted O(n) trade-off at personal scale (thousands of events).

    Parent closure (P0-0.1): new parents must resolve against existing
    ids ∪ batch ids, except for anchors in ``external_parents`` — the
    same rule verify_ledger applies, so "appended" implies "verifiable"
    and migration is complete: fresh dangling parents are refused here.
    Purge tombstones extend the allowlist automatically: ids recorded
    by a ``purge_receipt`` (§3.2 exception 2) are sanctioned-absent."""
    from .domain.ordering import purged_ids_from

    combined = list(existing_events) + list(new_events)
    missing = dangling_parents(
        combined,
        frozenset(external_parents) | purged_ids_from(combined))
    if missing:
        eid, parent = missing[0]
        raise ValueError(
            f"preflight rejected: {eid}: dangling parent {parent!r}"
            " (pre-migration anchors must be passed via external_parents)")
    conn = sqlite3.connect(":memory:")
    try:
        materialize_events(list(existing_events) + list(new_events), conn)
    except (ValueError, TypeError, sqlite3.Error) as exc:
        raise ValueError(f"preflight rejected: {exc}") from exc
    finally:
        conn.close()


def _materialize(ledger_dir: Path, conn: sqlite3.Connection) -> dict[str, str]:
    return materialize_entries(
        iter_ledger_entries(Path(ledger_dir),
                            tolerate_uncommitted_tail=True), conn)


def replay(ledger_dir: Path, db_path: str | Path | None = None):
    """Replay a ledger into a fresh database. Persistent output is atomically replaced.

    With ``db_path``, the layered strategy of review §6.3 applies: try the
    VERIFIED incremental path first (checkpoint prefixes + frontier
    proof + covered-state re-hash, O(delta)); fall back to a genesis
    full replay whenever anything is unprovable — the checkpoint is a
    cache, never a guess. The returned persistent connection pins a read
    transaction, and its metadata is read from that same generation. The
    caller closes or commits the connection to release the snapshot."""
    if db_path is None:
        conn = sqlite3.connect(":memory:")
        try:
            meta = _materialize(Path(ledger_dir), conn)
        except Exception:
            conn.close()
            raise
        return conn, meta

    # dynamic lookup through the projection.checkpoint module: tests patch
    # ``checkpoint.maintain``/``checkpoint.shutil.copyfile`` on it to
    # observe the incremental path (P1-1.2 fault-injection suites)
    from .projection import checkpoint as checkpoint_mod

    target = Path(db_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.is_file():
        result = checkpoint_mod.maintain(Path(ledger_dir), target)
        if result is not None:
            return result[0], result[1]

    captured_chunks: list[dict] = []
    entries = list(iter_ledger_entries(Path(ledger_dir),
                                       tolerate_uncommitted_tail=True,
                                       captured_chunks=captured_chunks))
    fd, scratch_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp",
                                        dir=target.parent)
    os.close(fd)
    scratch = Path(scratch_name)
    conn = sqlite3.connect(scratch)
    try:
        meta = materialize_events([e[0] for e in entries], conn,
                                  locations=[e[1:] for e in entries])
        conn.close()
        # atomic_replace (not a bare os.replace): bounded Windows
        # sharing-violation retry — the web holding memory.db open must
        # not turn a CLI replay into a PermissionError (review §8.1)
        atomic_replace(scratch, target)
    except Exception:
        conn.close()
        scratch.unlink(missing_ok=True)
        raise
    checkpoint_mod.write_checkpoint(
        target, checkpoint_mod.build_checkpoint(
            meta, [e[0] for e in entries], captured_chunks))
    return checkpoint_mod.open_published_projection(target)
