"""Incremental replay checkpoint (review §6 / P1-1.2).

A checkpoint is a DERIVED cache artifact — never a source of truth, never
an event parent, and always discardable: ``logical_state(incremental) ==
logical_state(full_replay)`` is the contract, and any doubt means full
replay (the caller falls back, never guesses).

What the checkpoint vouches for:

- per-chunk VERIFIED PREFIX: committed byte length + sha256 of those
  bytes. Validity = every recorded chunk still exists, did not shrink,
  and hashes identically over the recorded prefix (new bytes beyond it
  or whole new chunks are the delta);
- the event id→hash member set (fingerprint input, duplicate/conflict
  detection without re-scanning);
- current heads and event count of the covered state;
- the projection identity (schema/projector version) and its state hash.

The fast path is a PROOF, not an optimism: the delta must form a chain
whose first event parents EXACTLY the recorded head set (making every
existing event a transitive ancestor — so "apply delta after covered
state" is a valid topological order of the combined set), with each
subsequent event parenting its batch predecessor. Identical duplicates
union-merge away; anything else — explicit parents, offline branches,
edited prefixes, version drift — falls back to full replay.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import tempfile
from pathlib import Path

from .. import paths as paths_mod
from ..domain.codec import event_hash
from ..domain.events import validate_event
from ..domain.ordering import committed_events, heads_from_events
from .digest import fingerprint_of_members, state_hash
from .invariants import validate_materialized_state
from .projector import (
    PROJECTOR_VERSION,
    SCHEMA_VERSION,
    _apply_event,
    load_schema,
    rebuild_fts,
)

CHECKPOINT_NAME = "replay-checkpoint.json"
CHECKPOINT_VERSION = 2  # v1 did not validate cached SQL behavior before applying deltas
_HASH = re.compile(r"sha256:[0-9a-f]{64}\Z")
_META_KEYS = frozenset(("schema_version", "projector_version", "event_count",
                        "ledger_fingerprint", "state_hash"))


def _valid_hash(value) -> bool:
    return isinstance(value, str) and _HASH.fullmatch(value) is not None


def _valid_identity(value) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        value.encode("utf-8")
    except UnicodeError:
        return False
    return True


def valid_structure(cp) -> bool:
    """Reject malformed hints before they can become paths, offsets or parents."""
    if not isinstance(cp, dict):
        return False
    for key, expected in (("checkpoint_version", CHECKPOINT_VERSION),
                          ("schema_version", SCHEMA_VERSION),
                          ("projector_version", PROJECTOR_VERSION)):
        if type(cp.get(key)) is not int or cp[key] != expected:
            return False
    if not all(_valid_hash(cp.get(key)) for key in ("state_hash", "ledger_fingerprint")):
        return False
    if type(cp.get("event_count")) is not int or not 0 <= cp["event_count"] < 2**63:
        return False
    chunks, members, heads = (cp.get(key) for key in ("chunks", "members", "heads"))
    if not all(isinstance(value, list) for value in (chunks, members, heads)):
        return False
    names = set()
    for chunk in chunks:
        if not isinstance(chunk, dict):
            return False
        name = chunk.get("name")
        if not _valid_identity(name) or not name.endswith(".jsonl") \
                or any(char in name for char in ("/", "\\", ":", "\0")) \
                or os.path.normcase(name) in names:
            return False
        names.add(os.path.normcase(name))
        if any(type(chunk.get(key)) is not int or not 0 <= chunk[key] < 2**63
               for key in ("size", "lines")):
            return False
        if chunk["lines"] > chunk["size"] or not _valid_hash(chunk.get("sha256")):
            return False
    identities = set()
    for member in members:
        if not isinstance(member, (list, tuple)) or len(member) != 2:
            return False
        eid, digest = member
        if not _valid_identity(eid) or eid in identities \
                or not _valid_hash(digest):
            return False
        identities.add(eid)
    if any(not isinstance(head, str) or head not in identities for head in heads) \
            or len(set(heads)) != len(heads) or bool(heads) != bool(members):
        return False
    return cp["event_count"] <= len(members) <= sum(chunk["lines"] for chunk in chunks) and \
        fingerprint_of_members({tuple(member) for member in members}) == cp["ledger_fingerprint"]


def checkpoint_path(db_path: str | Path) -> Path:
    return Path(db_path).parent / CHECKPOINT_NAME


def _committed_length(path: Path) -> int:
    """Bytes up to and including the last newline — a torn tail is an
    uncommitted fragment and must not be vouched for (P1-1.1)."""
    data = path.read_bytes()
    if not data or data.endswith(b"\n"):
        return len(data)
    return data.rfind(b"\n") + 1


def _prefix_stats(path: Path, length: int) -> tuple[str, int]:
    """(sha256, complete-line count) of the committed prefix — the line
    count anchors absolute line numbers for delta entries."""
    h = hashlib.sha256()
    newlines = 0
    with path.open("rb") as fh:
        remaining = length
        while remaining > 0:
            block = fh.read(min(1 << 20, remaining))
            if not block:
                break
            h.update(block)
            newlines += block.count(b"\n")
            remaining -= len(block)
    return "sha256:" + h.hexdigest(), newlines


def scan_chunks(ledger_dir: Path) -> list[dict]:
    """Per-chunk committed prefix records (size, digest, line count)."""
    chunks = []
    for path in sorted(Path(ledger_dir).glob("*.jsonl")):
        length = _committed_length(path)
        digest, lines = _prefix_stats(path, length)
        chunks.append({"name": path.name, "size": length,
                       "sha256": digest, "lines": lines})
    return chunks


def build_checkpoint(meta: dict, events: list[dict], captured_chunks: list[dict]) -> dict:
    """Capture the covered state of a FULL materialization (meta comes
    from materialize_events over the same event list). Chunk records MUST
    come from the reader that produced these events, never a later scan of
    the live ledger. Concurrent appends remain beyond the covered boundary.
    """
    return {
        "checkpoint_version": CHECKPOINT_VERSION,
        "schema_version": SCHEMA_VERSION,
        "projector_version": PROJECTOR_VERSION,
        "chunks": [dict(chunk) for chunk in captured_chunks],
        "members": sorted({(ev["id"], event_hash(ev)) for ev in events}),
        "heads": heads_from_events(events),
        "event_count": int(meta["event_count"]),
        "state_hash": meta["state_hash"],
        "ledger_fingerprint": meta["ledger_fingerprint"],
    }


def write_checkpoint(db_path: str | Path, checkpoint: dict) -> Path:
    target = checkpoint_path(db_path)
    return paths_mod.atomic_write_text(
        target, json.dumps(checkpoint, ensure_ascii=False, indent=2))


def load_checkpoint(db_path: str | Path) -> dict | None:
    target = checkpoint_path(db_path)
    if not target.is_file():
        return None
    try:
        cp = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return cp if valid_structure(cp) else None


def validate_prefixes(ledger_dir: Path, cp: dict) -> bool:
    """§6.2 conditions 1–2: recorded chunks unchanged (no shrink,
    identical prefix digest); new bytes may only sit beyond recorded
    prefixes or in unrecorded chunks."""
    ledger_dir = Path(ledger_dir)
    if not valid_structure(cp):
        return False
    try:
        for recorded in cp.get("chunks", []):
            path = ledger_dir / recorded["name"]
            if not path.is_file():
                return False
            if path.stat().st_size < recorded["size"]:
                return False           # a chunk shrank: prefix rewritten
            digest, lines = _prefix_stats(path, recorded["size"])
            if digest != recorded["sha256"] or lines != recorded["lines"]:
                return False           # prefix bytes changed
    except (OSError, KeyError, TypeError):
        return False
    return True


def covers_ledger(ledger_dir: Path, cp: dict) -> bool:
    """Cheap currency gate for the append fast path: every chunk on disk
    must be recorded AND end exactly at its recorded committed prefix.

    validate_prefixes proves recorded bytes are unchanged, but bytes
    BEYOND a recorded prefix — a torn crash fragment or another writer's
    not-yet-maintained committed batch — leave the checkpoint's heads
    stale. Trusting them would bury a fragment under new lines (the
    fragment and the first new line merge into one garbage line that
    breaks every reader and that repair cannot truncate, since it now
    ends with a newline) or fork the DAG off stale heads. O(chunks)
    stats only; any doubt sends the caller to the strict full scan."""
    if not valid_structure(cp):
        return False
    recorded = {c["name"]: c["size"] for c in cp["chunks"]}
    try:
        actual = {path.name: path.stat().st_size for path in Path(ledger_dir).glob("*.jsonl")}
    except OSError:
        return False
    return recorded == actual


def read_delta(ledger_dir: Path, cp: dict) -> tuple[list[tuple], dict]:
    """(entries, chunk_stats) for every complete line beyond the recorded
    prefixes. Entries are (event, chunk, line, byte_offset) with ABSOLUTE
    line numbers; chunk_stats maps chunk name -> {"size", "lines"} for
    the exact boundary the entries cover (recorded prefix + delta lines
    read) — a concurrent append landing later stays beyond it. Like full
    replay, only the final chunk may have an uncommitted trailing fragment.
    """
    ledger_dir = Path(ledger_dir)
    if not valid_structure(cp):
        raise ValueError("invalid checkpoint structure")
    recorded = {c["name"]: c for c in cp.get("chunks", [])}
    delta: list[tuple] = []
    stats: dict[str, dict] = {}
    chunk_paths = sorted(ledger_dir.glob("*.jsonl"))
    for chunk_index, path in enumerate(chunk_paths):
        prefix = recorded.get(path.name, {})
        start, line_start = prefix.get("size", 0), prefix.get("lines", 0)
        offset = start
        lines_read = 0
        hasher = hashlib.sha256()
        with path.open("rb") as fh:
            remaining = start
            prefix_lines = 0
            while remaining:
                block = fh.read(min(1 << 20, remaining))
                if not block:
                    raise ValueError("checkpoint prefix shrank during delta read")
                hasher.update(block)
                prefix_lines += block.count(b"\n")
                remaining -= len(block)
            if prefix and ("sha256:" + hasher.hexdigest() != prefix["sha256"]
                           or prefix_lines != line_start):
                raise ValueError("checkpoint prefix changed during delta read")
            for lineno, raw in enumerate(fh, line_start + 1):
                if not raw.endswith(b"\n"):
                    if chunk_index == len(chunk_paths) - 1:
                        break          # final uncommitted fragment
                    raise ValueError(
                        f"{path.name}:{lineno}: uncommitted tail line"
                        " (no trailing newline in a non-final chunk)")
                offset += len(raw)
                lines_read += 1
                hasher.update(raw)
                line = raw.decode("utf-8").strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(
                        f"{path.name}:{lineno}: invalid JSON: {exc}"
                    ) from exc
                # genesis applies iter_ledger_entries' envelope rules and
                # materialize_events' hash check to every line; the delta
                # is new bytes no prefix digest vouches for, so it must
                # pass the SAME gate or incremental would accept what a
                # full replay rejects
                validate_event(ev)
                stored = ev.get("hash")
                if stored is not None and stored != event_hash(ev):
                    raise ValueError(
                        f"{path.name}:{lineno} [{ev.get('id')}]:"
                        " envelope hash mismatch")
                delta.append((ev, path.name, lineno, offset - len(raw)))
        stats[path.name] = {"size": offset,
                            "lines": line_start + lines_read,
                            "sha256": "sha256:" + hasher.hexdigest()}
    if not set(recorded) <= stats.keys():
        raise ValueError("checkpoint chunk disappeared during delta read")
    return delta, stats


def read_delta_entries(ledger_dir: Path, cp: dict) -> list[tuple]:
    return read_delta(ledger_dir, cp)[0]


def chunk_records(ledger_dir: Path, stats: dict) -> list[dict]:
    """Bind the bytes captured by read_delta, never a later live rewrite.

    ``ledger_dir`` is retained for existing callers; this function does no IO.
    """
    return [{"name": name, "size": stats[name]["size"],
             "sha256": stats[name]["sha256"], "lines": stats[name]["lines"]}
            for name in sorted(stats)]


def _known_hashes(cp: dict) -> dict:
    return {eid: eh for eid, eh in (cp.get("members") or [])}


def _new_events(cp: dict, delta_entries: list[tuple]) -> list[dict]:
    """Delta events that are NOT identical duplicates of covered members
    (conflicting duplicates were already refused by frontier_provable)."""
    known = _known_hashes(cp)
    return [ev for ev, *_ in delta_entries
            if ev["id"] not in known or known[ev["id"]] != event_hash(ev)]


def frontier_provable(cp: dict, delta_entries: list[tuple] | list[dict],
                      events_only: bool = False) -> bool:
    """§6.2 conditions 3–5, conservative form: identical duplicates
    union-merge away, conflicting ones refuse; the remaining NEW events
    must chain with the first parenting EXACTLY the recorded head set
    (every existing event becomes a transitive ancestor, so
    delta-after-covered-state is a valid topo order) and each successor
    parenting exactly its batch predecessor."""
    if not valid_structure(cp):
        return False
    if events_only:
        delta_entries = [(ev, None, None, None) for ev in delta_entries]
    known = _known_hashes(cp)
    new: list[dict] = []
    seen_new: set[str] = set()
    for ev, *_ in delta_entries:
        eid = ev.get("id")
        stored = known.get(eid)
        if stored is not None:
            if stored != event_hash(ev):
                return False          # conflicting duplicate id
            continue                  # identical duplicate: union-merge
        if eid in seen_new:
            return False              # duplicate id INSIDE the delta:
        seen_new.add(eid)             # genesis topo_sort rules on it
        new.append(ev)                # (self-parent chains can fake one)
    if not new:
        return True                   # pure duplicate re-append: no-op
    heads = set(cp.get("heads") or [])
    previous: str | None = None
    for ev in new:
        parents = ev.get("parents") or []
        if previous is None:
            if set(parents) != heads:
                return False
        elif list(parents) != [previous]:
            return False
        previous = ev["id"]
    return True


def apply_delta(conn: sqlite3.Connection, cp: dict,
                delta_entries: list[tuple], *,
                compute_hash: bool = True) -> dict:
    """Apply the PROVEN delta to a connection already holding the covered
    state; refresh FTS, locations, and meta rows. Returns
    {"meta", "checkpoint", "applied"}. The caller owns proving and any
    verification of the covered state.

    ``compute_hash=False`` is the preflight tier: apply + cross-row
    validation only (no FTS rebuild, no state-hash recomputation) — the
    throwaway in-memory copy only needs the RULES to pass."""
    known = {eid for eid, _ in (cp.get("members") or [])}
    members = {(eid, eh) for eid, eh in (cp.get("members") or [])}
    applied = 0
    for ev, chunk, line, offset in delta_entries:
        eid = ev["id"]
        if eid in known:
            continue                  # identical duplicate (genesis
        known.add(eid)                # collapses re-appends within the
        _apply_event(conn, ev)   # delta too: never apply twice)
        if chunk is not None:
            conn.execute(
                "INSERT OR REPLACE INTO ledger_locations"
                " (event_id, chunk, line, byte_offset) VALUES (?,?,?,?)",
                (eid, chunk, line, offset))
        members.add((eid, event_hash(ev)))
        # event_count basis excludes batch_commit markers (protocol
        # bookkeeping, same as materialize_events)
        if ev["kind"] != "batch_commit":
            applied += 1
    if not compute_hash:
        validate_materialized_state(conn)
        return {"applied": applied}
    rebuild_fts(conn)
    validate_materialized_state(conn)
    digest = state_hash(conn)
    events_count = int(cp["event_count"]) + applied
    fingerprint = fingerprint_of_members(members)
    for key, value in (("state_hash", digest),
                       ("event_count", str(events_count)),
                       ("ledger_fingerprint", fingerprint),
                       ("schema_version", str(SCHEMA_VERSION)),
                       ("projector_version",
                        str(PROJECTOR_VERSION))):
        conn.execute("INSERT OR REPLACE INTO replay_meta VALUES (?,?)",
                     (key, value))
    conn.commit()
    # heads of the combined set: recorded heads survive unless the delta
    # parents them; new ids survive unless a later new event parents them
    # (a provable chain leaves exactly the final one)
    new = _new_events(cp, delta_entries)
    if new:
        parented = {p for ev in new for p in (ev.get("parents") or [])}
        new_ids = {ev["id"] for ev in new}
        heads = sorted((set(cp.get("heads") or []) - parented)
                       | (new_ids - parented))
    else:
        heads = list(cp.get("heads") or [])
    new_cp = dict(cp)
    new_cp["members"] = sorted([eid, eh] for eid, eh in members)
    new_cp["heads"] = heads
    new_cp["event_count"] = events_count
    new_cp["state_hash"] = digest
    new_cp["ledger_fingerprint"] = fingerprint
    return {"meta": dict(conn.execute(
        "SELECT key, value FROM replay_meta").fetchall()),
        "checkpoint": new_cp, "applied": applied}


def _db_meta(conn: sqlite3.Connection) -> dict:
    return dict(conn.execute("SELECT key, value FROM replay_meta").fetchall())


def open_published_projection(db_path: str | Path) -> tuple[sqlite3.Connection, dict]:
    """Open the published generation and bind its own metadata to its rows.

    Another maintainer may publish after our replace/checkpoint write. Never
    return our former scratch metadata with a connection to that newer file.
    The read transaction pins whichever generation this connection opens;
    callers own the connection and close or commit it to release the snapshot.
    The connection remains writable, preserving existing replay callers.
    """
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("BEGIN")
        return conn, _db_meta(conn)
    except BaseException:
        conn.close()
        raise


def matches_checkpoint(conn: sqlite3.Connection, cp: dict) -> bool:
    """Verify a frozen projection, including the frontier used for parenting.

    Callers must pin the connection generation or use an in-memory/scratch
    copy. Recorded metadata alone cannot vouch for a checkpoint's heads.
    """
    try:
        if not execution_schema_valid(conn):
            return False
        meta = _db_meta(conn)
        logical_hash = state_hash(conn)
        events = conn.execute(
            "SELECT event_id,parents_json,kind,payload_hash FROM memory_events NOT INDEXED")
        return projection_binding_valid(cp, meta, logical_hash, events)
    except (sqlite3.Error, ValueError, TypeError, KeyError):
        return False


def execution_schema_valid(conn: sqlite3.Connection) -> bool:
    """Prove cached SQL objects and ordinary indexes safe for reducer execution.

    A passive trigger can preserve every existing logical row and still forge
    the next reducer result. Compare against a fresh current schema, then
    check physical index/table consistency; a logical hash proves neither.
    Query readers that reconstruct their own schema do not need this gate.
    """
    expected = sqlite3.connect(":memory:")
    try:
        expected.executescript(load_schema())
        sql = "SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name"
        if conn.execute(sql).fetchall() != expected.execute(sql).fetchall():
            return False
        # quick_check intentionally omits index/table consistency checks.
        # Accept only the exact healthy result, including on older runtimes.
        return conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    except (OSError, sqlite3.Error):
        return False
    finally:
        expected.close()


def projection_binding_valid(cp: dict, meta: dict, logical_hash: str, event_rows) -> bool:
    """Check hints against already hash-verified rows of the SAME generation.

    ``event_rows`` are (id, parents_json, kind, envelope_hash). The caller
    supplies the freshly computed logical hash, never the replay_meta row.
    Query snapshots can reuse their frozen rows without another table scan.
    """
    if not valid_structure(cp) or set(meta) != _META_KEYS \
            or logical_hash != cp["state_hash"] \
            or any(meta[key] != str(cp[key]) for key in _META_KEYS):
        return False
    members, parented = {}, set()
    business = 0
    try:
        for eid, parents_json, kind, digest in event_rows:
            parents = json.loads(parents_json)
            if not isinstance(parents, list) or any(not isinstance(p, str) for p in parents) \
                    or not isinstance(eid, str) or eid in members or not _valid_hash(digest):
                return False
            members[eid] = digest
            parented.update(parents)
            business += kind != "batch_commit"
    except (ValueError, TypeError):
        return False
    return (members == dict(cp["members"])
            and set(cp["heads"]) == members.keys() - parented
            and business == cp["event_count"]
            and fingerprint_of_members(set(members.items())) == cp["ledger_fingerprint"])


def file_matches_checkpoint(db_path: str | Path, cp: dict) -> bool:
    """Read-only pinned proof for callers that do not need an owned reducer copy."""
    conn = None
    try:
        conn = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True)
        conn.execute("BEGIN")
        return matches_checkpoint(conn, cp)
    except (OSError, sqlite3.Error, ValueError, TypeError):
        return False
    finally:
        if conn is not None:
            conn.close()


class _OwnedPreflight:
    """One-use proof and reducer target, created only after full validation."""

    def __init__(self, conn: sqlite3.Connection, cp: dict):
        self._conn = conn
        self._used = False
        # Freeze the verified hints along with the exclusive copied database.
        # Caller mutation of the parsed JSON cannot alter the proof later.
        self._checkpoint = {
            **cp, "heads": list(cp["heads"]),
            "members": [list(member) for member in cp["members"]],
            "chunks": [dict(chunk) for chunk in cp["chunks"]],
        }
        self._heads = tuple(cp["heads"])

    @property
    def heads(self) -> tuple[str, ...]:
        return self._heads

    def preflight(self, prepared: list[dict]) -> bool:
        if self._conn is None or self._used:
            return False
        self._used = True  # a failed reducer may have partially changed this copy
        try:
            if not frontier_provable(self._checkpoint, prepared, events_only=True):
                return False
            apply_delta(self._conn, self._checkpoint,
                        [(ev, None, None, None) for ev in prepared], compute_hash=False)
            return True
        except Exception:  # noqa: BLE001 — unprovable means full replay
            return False

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None


def verified_preflight_copy(cp: dict, db_path: str | Path) -> _OwnedPreflight | None:
    """Return an owned, fully validated memory copy or None for full fallback.

    The caller closes the returned proof, including on early return/errors.
    Its heads and single preflight share the SAME verified generation. Schema,
    physical index integrity, logical hash and DAG binding are all checked on
    the actual backup; the disk handle is released before that full gate.
    """
    db_path = Path(db_path)
    if not db_path.is_file():
        return None
    disk = None
    mem: sqlite3.Connection | None = None
    transferred = False
    try:
        disk = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)
        disk.execute("BEGIN")
        mem = sqlite3.connect(":memory:")
        disk.backup(mem)
        disk.close()
        disk = None
        if not matches_checkpoint(mem, cp):
            return None
        proof = _OwnedPreflight(mem, cp)
        transferred = True
        return proof
    except (OSError, sqlite3.Error, ValueError, TypeError):
        return None
    finally:
        if disk is not None:
            disk.close()
        if mem is not None and not transferred:
            mem.close()


def fast_preflight(cp: dict, db_path: str | Path,
                   prepared: list[dict]) -> bool:
    """Safe standalone entry: acquire and fully validate its own copied state.

    Callers cannot provide a trusted flag or substitute an unchecked connection.
    The writer uses an owned proof directly to also derive implicit parents from
    this same verified generation, avoiding another full gate on the live file.
    """
    proof = verified_preflight_copy(cp, db_path)
    if proof is None:
        return False
    try:
        return proof.preflight(prepared)
    finally:
        proof.close()


def maintain(ledger_dir: Path, db_path: str | Path) -> tuple | None:
    """VERIFIED incremental maintenance of a persistent projection:
    validates prefixes, reads the delta, proves the frontier, RE-HASHES
    the covered db state (full verification), applies, and atomically
    replaces db + checkpoint. Returns (conn, meta, "incremental") on
    success; None means "not provable — caller must full-replay"."""
    ledger_dir = Path(ledger_dir)
    db_path = Path(db_path)
    cp = load_checkpoint(db_path)
    if cp is None or not validate_prefixes(ledger_dir, cp):
        return None
    if not db_path.is_file():
        return None
    try:
        delta, chunk_stats = read_delta(ledger_dir, cp)
    except (OSError, ValueError):
        return None  # changed prefixes or malformed input require full replay
    if not frontier_provable(cp, delta):
        return None
    # batch protocol (§4.3 方案 B): a delta holding members of an
    # UNVERIFIED batch (crash orphan without its marker, torn marker) is
    # not incrementally provable — applying it would surface a
    # half-applied semantic unit. Fall back to the genesis full replay,
    # which filters uncommitted batches correctly.
    _committed, uncommitted = committed_events([e[0] for e in delta])
    if uncommitted:
        return None
    # unique scratch name (same pattern as replay's full path): two
    # concurrent maintains must never copy into the SAME temp file —
    # one's sqlite writes would land in the other's truncated copy
    fd, scratch_name = tempfile.mkstemp(prefix=f".{db_path.name}.incr.",
                                        dir=db_path.parent)
    os.close(fd)
    scratch = Path(scratch_name)
    try:
        shutil.copyfile(db_path, scratch)
    except OSError:
        scratch.unlink(missing_ok=True)
        return None          # concurrent atomic_replace: unprovable, not an error
    conn = sqlite3.connect(scratch)
    try:
        # Re-hash the COPIED covered state — never the live file. The
        # live db can be atomically replaced between a pre-copy check and
        # the copy itself (a concurrent append's maintain), and applying
        # a delta proven against the OLD checkpoint onto a NEWER db would
        # double-apply additive receipts into a self-consistent lie the
        # recorded state hash would then vouch for.
        if not matches_checkpoint(conn, cp):
            conn.close()
            scratch.unlink(missing_ok=True)
            return None               # covered state tampered/stale
        result = apply_delta(conn, cp, delta)
        conn.close()
        paths_mod.atomic_replace(scratch, db_path)
    except BaseException:
        conn.close()
        scratch.unlink(missing_ok=True)
        raise
    # advance chunk records to the exact boundary the applied delta
    # covered — a concurrent append lands beyond it and stays discoverable
    result["checkpoint"]["chunks"] = chunk_records(ledger_dir, chunk_stats)
    write_checkpoint(db_path, result["checkpoint"])
    live, live_meta = open_published_projection(db_path)
    return live, live_meta, "incremental"
