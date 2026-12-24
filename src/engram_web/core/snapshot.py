"""Fingerprint-keyed snapshot: one replay + state assembly, dropped wholesale.

No server-owned state beyond this cache. Every read endpoint consumes the
same snapshot, so search / graph traversal / drill are consistent and every
response can carry the fingerprint that reproduces it.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from engram.domain.ordering import committed_events
from engram.ledger import iter_ledger_entries
from engram.projection import checkpoint
from engram.projection.projector import materialize_events
from engram.query import scoring

from . import similar

RECALLABLE = ("active", "disputed")
GHOST = ("superseded", "expired", "retracted", "forgotten")


def _now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class _SharedCursor:
    """Cursor whose every sqlite3 touch holds the owning connection's
    lock — interleaved cursors stay legal, unsynchronized ones corrupt."""

    def __init__(self, cur, lock: threading.Lock):
        self._cur = cur
        self._lock = lock

    def fetchone(self):
        with self._lock:
            return self._cur.fetchone()

    def fetchall(self):
        with self._lock:
            return self._cur.fetchall()

    def fetchmany(self, size):
        with self._lock:
            return self._cur.fetchmany(size)

    def __iter__(self):
        while True:
            row = self.fetchone()
            if row is None:
                return
            yield row

    def close(self):
        with self._lock:
            self._cur.close()

    def __getattr__(self, name):
        return getattr(self._cur, name)


class _SharedConn:
    """Serialize EVERY statement on the snapshot connection.

    ``check_same_thread=False`` only disables sqlite3's thread-affinity
    check — it does not make concurrent use safe. FastAPI runs sync
    endpoints in a threadpool, so several requests can touch the one
    in-memory connection at once; unsynchronized, that corrupts
    statement/cursor state (observed live: ``fetchone()`` returning
    None, 0-length rows, ``InterfaceError: bad parameter or other API
    misuse`` — each in a DIFFERENT endpoint). One lock per connection
    restores correctness; interleaving BETWEEN row fetches stays legal,
    and this is a single-user local surface where the serialization
    cost is irrelevant next to correctness. The snapshot is built on
    the RAW connection (single-threaded under the refresh lock); only
    the published snapshot rides the proxy."""

    def __init__(self, conn: sqlite3.Connection):
        self._conn = conn
        self._lock = threading.Lock()
        self._changes = conn.total_changes

    def copy_to(self, target):
        """Copy only a clean, published generation, never mutate a leased connection."""
        with self._lock:
            if self._conn.in_transaction or self._conn.total_changes != self._changes:
                return False
            self._conn.backup(target)
            return True

    def execute(self, sql, params=()):
        with self._lock:
            cur = self._conn.execute(sql, tuple(params))
        return _SharedCursor(cur, self._lock)

    def executemany(self, sql, seq):
        with self._lock:
            return self._conn.executemany(sql, seq)

    def close(self):
        with self._lock:
            self._conn.close()

    def __getattr__(self, name):
        return getattr(self._conn, name)


@dataclass
class Snapshot:
    fingerprint: str
    state_hash: str
    event_count: int
    built_at: str
    conn: sqlite3.Connection
    # graph assembly (built once per snapshot)
    nodes: list[dict] = field(default_factory=list)
    ghosts: list[dict] = field(default_factory=list)
    edges: dict = field(default_factory=dict)   # real/history/similar
    adjacency: dict[str, list[tuple[str, dict]]] = field(default_factory=dict)
    nodes_by_id: dict[str, dict] = field(default_factory=dict)
    all_nodes_by_id: dict[str, dict] = field(default_factory=dict)
    topics: dict[str, dict] = field(default_factory=dict)
    documents: dict = field(default_factory=dict)
    limits: dict = field(default_factory=dict)
    feedback: dict = field(default_factory=dict)
    # lease bookkeeping (review §13.2): guarded by the owning Snapshots
    # lock. A leased snapshot's connection stays open across ANY number
    # of refreshes; an unleased retired one is reclaimed immediately.
    _leases: int = field(default=0, repr=False)
    _closed: bool = field(default=False, repr=False)

    def neighbors(self, mid: str):
        return self.adjacency.get(mid, ())

    def node_map(self) -> dict[str, dict]:
        return self.nodes_by_id


def _build_graph(conn: sqlite3.Connection, snap: Snapshot,
                 ledger_dir: Path,
                 derived_override: str | Path | None = None) -> None:
    as_of = scoring.normalize_as_of(_now_iso())
    scored = {s["memory_id"]: s for s in scoring.rank(conn, as_of)}
    touches = scoring.receipt_touches(conn)

    rows = conn.execute(
        "SELECT memory_id, type, scope, text, level, status, confidence,"
        " importance, recorded_at, last_recalled_at, recall_count,"
        " usage_count, adopted, semantic_key, payload_json"
        " FROM memory_nodes").fetchall()

    def node_from(row) -> dict:
        from .applicability import policy

        (mid, mtype, scope, text, level, status, conf, imp, recorded_at,
         last_recalled, recall_count, usage_count, adopted, semantic_key,
         payload_json) = row
        try:
            payload = json.loads(payload_json) or {}
        except (ValueError, TypeError):
            payload = {}
        bounds = policy(payload)
        if bounds is not None:
            snap.limits[mid] = bounds
        vol = payload.get("volatility", "medium")
        s = scored.get(mid)
        hl_days = float(s["half_life"]["days"]) if s else 30.0
        anchor = scoring.live_anchor(recorded_at, last_recalled,
                                     touches.get(mid, ()), as_of)
        return {
            "id": mid, "type": mtype, "scope": scope, "text": text,
            "level": level, "status": status,
            "confidence": conf, "importance": imp,
            "volatility": vol,
            "recall_count": recall_count, "usage_count": usage_count,
            "adopted": bool(adopted),
            "semantic_key": semantic_key,
            "recorded_at": recorded_at,
            "score": s["score"] if s else 0.0,
            "anchor": anchor.isoformat() if anchor else None,
            "h_days": round(hl_days, 3),
            "degree": 0,
        }

    degree: dict[str, int] = {}

    def bump(a: str, b: str) -> None:
        degree[a] = degree.get(a, 0) + 1
        degree[b] = degree.get(b, 0) + 1

    # -- layer 1: real edges (ledger facts) ------------------------------
    real = []
    for src, dst, rel, w in conn.execute(
            "SELECT src, dst, relation, weight FROM memory_edges"):
        real.append({"src": src, "dst": dst, "relation": rel,
                     "weight": round(w, 3) if w is not None else 0.5})
        bump(src, dst)

    # -- layer 2: history chains (old -> successor) ------------------------
    # A supersede event retires its target but does not name a successor;
    # the ledger's supersedes/derived_from edges do. Facts either way.
    # BRANCHING-AWARE (P1-1.5, review §10.3): two concurrent updates of
    # the same memory yield TWO edges — a dict[old] = new would keep only
    # whichever row came last and silently drop the other branch. Keep
    # the edge LIST, deterministically ordered; resolving "who is the
    # current version" is graph.active_descendants' job, not a
    # traversal-order accident.
    history = []
    for src, dst in conn.execute(
            "SELECT src, dst FROM memory_edges WHERE relation IN"
            " ('supersedes','derived_from') ORDER BY relation, src"):
        history.append({"src": dst, "dst": src, "relation": "history"})
        bump(dst, src)

    nodes, ghosts = [], []
    for row in rows:
        n = node_from(row)
        n["degree"] = degree.get(n["id"], 0)
        (nodes if n["status"] in RECALLABLE else ghosts).append(n)
    nodes.sort(key=lambda n: (-n["score"], n["id"]))
    ghosts.sort(key=lambda n: n["id"])

    # -- layer 3: similar edges (derived view, trigram top-k) -------------
    # P2-2.6 (review §10.6): digest-cached under <derived>/similar/ —
    # steady-state refresh is one file read; recomputation happens only
    # when recallable texts actually change (receipt churn never pays),
    # and the posting-candidate path keeps large sets subquadratic
    # PLAN-deepdream P0: historical viewing passes an explicit
    # derived_override OUTSIDE the backup so drills never grow caches
    # inside a frozen snapshot directory.
    sim = similar.ensure_edges(nodes, ledger_dir,
                               derived_override=derived_override,
                               k=3, floor=0.12)
    for e in sim:
        bump(e["src"], e["dst"])

    snap.nodes = nodes
    snap.ghosts = ghosts
    snap.nodes_by_id = {n["id"]: n for n in nodes}
    snap.all_nodes_by_id = {n["id"]: n for n in nodes + ghosts}
    snap.edges = {"real": real, "history": history, "similar": sim}

    # adjacency over the union graph, bidirectional, with layer tags
    adj: dict[str, list[tuple[str, dict]]] = {}
    layers = [("real", e) for e in real] + \
             [("history", e) for e in history] + \
             [("similar", e) for e in sim]
    for layer, e in layers:
        w = e.get("weight", e.get("sim", 0.5))
        meta = {"layer": layer, "relation": e.get("relation", "similar"),
                "weight": w}
        adj.setdefault(e["src"], []).append((e["dst"], meta))
        adj.setdefault(e["dst"], []).append((e["src"], meta))
    snap.adjacency = {k: sorted(v, key=lambda t: (-t[1]["weight"], t[0]))
                      for k, v in adj.items()}


class Snapshots:
    """Cache of exactly one live snapshot, refreshed on fingerprint change.

    Connection lifecycle is LEASED (review §13.2): a request pins the
    snapshot with ``lease()``/``acquire()`` and the connection stays open
    until the last lease releases — no matter how many refreshes land in
    between. An unleased snapshot retired by a refresh is closed
    immediately; the old two-generation heuristic could close a
    connection an in-flight reader was still querying."""

    def __init__(self, ledger_dir: Path,
                 derived_root: str | Path | None = None):
        self.ledger_dir = Path(ledger_dir)
        # where derived caches (similar-view) may land. None = resolve
        # from the ledger path (live behavior). Historical viewing sets
        # this to a scratch dir so backups stay byte-frozen (P0).
        self.derived_root = derived_root
        self._lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._snap: Snapshot | None = None
        self._checkpoint = None
        self._retired: list[Snapshot] = []
        self._closed = False

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    def _require_open_locked(self) -> None:
        if self._closed:
            raise RuntimeError("snapshot manager is closed")

    # -- lifecycle ---------------------------------------------------------
    def _journal_delta(self, conn, previous):
        """Validate every old byte before incrementally applying new non-memory events.

        A fork, a batch (including an orphan), a rewritten file or an ordinary
        memory update uses full replay. No checkpoint is loaded from disk.
        """
        cp = self._checkpoint
        if not previous or not cp:
            return None
        try:
            delta, stats = checkpoint.read_delta(self.ledger_dir, cp)
        except (OSError, ValueError, TypeError):
            return None
        if not delta:
            return previous
        if any(e["kind"] not in ("session_note", "checkpoint", "project_link")
               or "batch_id" in e["payload"] for e, *_ in delta):
            return None
        # A duplicate in a newly imported, earlier-sorting chunk can
        # change the canonical point-read location even when its id agrees.
        if not {e["id"] for e, *_ in delta}.isdisjoint(eid for eid, _ in cp["members"]):
            return None
        if not checkpoint.frontier_provable(cp, delta):
            return None
        if not previous.conn.copy_to(conn):
            return None
        result = checkpoint.apply_delta(conn, cp, delta)
        result["checkpoint"]["chunks"] = checkpoint.chunk_records(self.ledger_dir, stats)
        return result

    def refresh(self, *, force=False) -> Snapshot:
        # Only one builder may run at once. Without this lock an older build
        # can finish after a newer one and replace the live snapshot.
        with self._lock:
            self._require_open_locked()
        with self._refresh_lock:
            with self._lock:
                self._require_open_locked()
                previous = self._snap
            # FastAPI uses threadpool workers, hence check_same_thread=False.
            conn = sqlite3.connect(":memory:", check_same_thread=False)
            published = False
            try:
                result = None
                if previous and not force:
                    self.acquire(previous)
                    try:
                        result = self._journal_delta(conn, previous)
                    finally:
                        self.release(previous)
                    if result is previous:
                        with self._lock:
                            self._require_open_locked()
                            return previous
                if result:
                    meta, cp = result["meta"], result["checkpoint"]
                else:
                    # Only complete lines count, including for the captured
                    # prefix. An incomplete atomic batch disables reuse.
                    chunks = []
                    entries = list(iter_ledger_entries(
                        self.ledger_dir, tolerate_uncommitted_tail=True, captured_chunks=chunks))
                    events = [entry[0] for entry in entries]
                    meta = materialize_events(
                        events, conn, locations=[entry[1:] for entry in entries])
                    cp = (None if committed_events(events)[1] else
                          checkpoint.build_checkpoint(meta, events, chunks))
                snap = Snapshot(
                    fingerprint=meta["ledger_fingerprint"],
                    state_hash=meta["state_hash"],
                    event_count=int(meta["event_count"]),
                    built_at=_now_iso(),
                    conn=conn,
                )
                _build_graph(conn, snap, self.ledger_dir,
                             derived_override=self.derived_root)
                from . import feedback, semantic, topics

                snap.topics = topics.project(conn)
                snap.documents = semantic.documents(snap)
                snap.feedback = feedback.project(snap)
                # The builder owns the connection until publication succeeds.
                # A concurrent close invalidates this private generation.
                snap.conn = _SharedConn(conn)
                with self._lock:
                    self._require_open_locked()
                    if self._snap:
                        self._retired.append(self._snap)
                    self._reclaim_locked()
                    self._snap = snap
                    self._checkpoint = cp
                    published = True
                return snap
            finally:
                if not published:
                    conn.close()

    def _reclaim_locked(self) -> None:
        """Close retired snapshots with no outstanding leases. Caller
        holds ``self._lock``."""
        keep: list[Snapshot] = []
        for old in self._retired:
            if old._leases <= 0:
                self._close_quietly(old)
            else:
                keep.append(old)     # someone is still reading it
        self._retired = keep

    @staticmethod
    def _close_quietly(snap: Snapshot) -> None:
        try:
            snap.conn.close()
        except sqlite3.Error:
            pass
        finally:
            snap._closed = True

    def acquire(self, snap: Snapshot | None = None) -> Snapshot:
        """Pin a snapshot (default: the live one). The connection stays
        open until the matching ``release`` — across any number of
        refreshes. Returns the snapshot for chaining."""
        target = snap if snap is not None else self.get()
        with self._lock:
            self._require_open_locked()
            if target._closed:
                raise RuntimeError(
                    "cannot lease a closed snapshot"
                    " (released after retirement?)")
            target._leases += 1
        return target

    def release(self, snap: Snapshot) -> None:
        """Drop one lease. The last release of a retired snapshot closes
        its connection; the live snapshot stays open for future readers."""
        close_now = False
        with self._lock:
            snap._leases -= 1
            if snap._leases <= 0 and snap is not self._snap:
                try:
                    self._retired.remove(snap)
                except ValueError:
                    pass           # already reclaimed: nothing to do
                else:
                    close_now = True
        if close_now:
            self._close_quietly(snap)

    def lease(self):
        """Request-scoped context manager: pins the live snapshot for the
        duration of one handler. Long-lived consumers (SSE generators)
        use ``acquire``/``release`` and re-lease on generation swap."""
        from contextlib import contextmanager

        @contextmanager
        def _leased():
            snap = self.acquire()
            try:
                yield snap
            finally:
                self.release(snap)
        return _leased()

    def get(self) -> Snapshot:
        with self._lock:
            self._require_open_locked()
            snap = self._snap
        if snap is None:
            return self.refresh()
        return snap

    def close(self) -> None:
        """Terminal close: refuse new work and retire all current state.

        Existing leases remain usable until release. In-flight builders own
        their private connections and must discard them at publication.
        """
        with self._lock:
            self._closed = True
            if self._snap is not None:
                self._retired.append(self._snap)
            self._snap = None
            self._reclaim_locked()
