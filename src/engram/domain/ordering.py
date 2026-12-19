"""Event-set ordering: dedup, parent closure, topological sort (review §8.2).

Pure algorithms over a list of event dicts — no I/O, no database. The
projector consumes ``topo_sort``; append preflight and verify share
``dangling_parents`` so "appended" implies "verifiable" (PLAN P0-A).

``batch_digest``/``committed_events`` implement the batch_commit
crash-atomicity protocol (§4.3 方案 B): an atomic batch is a run of
member events whose payload carries the same ``batch_id`` plus ONE
trailing ``batch_commit`` marker naming that id, the member count, and a
digest over the members. A batch is COMMITTED iff its marker is present
and the claim verifies (members complete, count exact, digest
matching); anything else — crash-orphan members without a marker, a
torn marker, digest drift, a count mismatch, two markers claiming one
id — leaves the batch's lines in the ledger but OUT of every replay,
preflight, and heads computation. Membership lives in the (hashed)
payload, never the envelope, so event identity is untouched and
git-union merges of batched ledgers stay order-insensitive.
"""
from __future__ import annotations

import hashlib
import heapq

from .codec import event_hash
from .times import normalize_ts


def topo_sort(events: list[dict]) -> list[dict]:
    """Kahn's algorithm over parents; frontier ordered by (ts, id) for
    determinism. Identical duplicate events (union-merge artifacts) collapse
    silently; conflicting duplicates raise. Parents outside the ledger are
    ignored here (tolerance for allowlisted pre-migration anchors — the
    append path and verify enforce closure; see dangling_parents)."""
    by_id: dict[str, dict] = {}
    for ev in events:
        eid = ev["id"]
        if eid in by_id:
            if event_hash(by_id[eid]) != event_hash(ev):
                raise ValueError(f"conflicting duplicate event id: {eid}")
            continue
        by_id[eid] = ev
    indeg: dict[str, int] = {eid: 0 for eid in by_id}
    children: dict[str, list[str]] = {}
    for eid, ev in by_id.items():
        for p in ev["parents"]:
            if p in by_id:
                indeg[eid] += 1
                children.setdefault(p, []).append(eid)
    # canonical UTC key: lexicographic == chronological regardless of the
    # offset format a legacy event carried (P0-0.2)
    ts_key = {eid: normalize_ts(ev["ts"]) for eid, ev in by_id.items()}
    ready = [(ts_key[e], e) for e, d in indeg.items() if d == 0]
    heapq.heapify(ready)
    ordered: list[dict] = []
    while ready:
        _, eid = heapq.heappop(ready)
        ordered.append(by_id[eid])
        for c in children.get(eid, []):
            indeg[c] -= 1
            if indeg[c] == 0:
                heapq.heappush(ready, (ts_key[c], c))
    if len(ordered) != len(by_id):
        raise ValueError("cycle detected in event parents")
    return ordered


def dangling_parents(events: list[dict],
                     external_parents: frozenset[str] | set[str] = frozenset()
                     ) -> list[tuple[str, str]]:
    """THE parent-closure rule, shared by append preflight and verify
    (P0-0.1): every parent must be an event id in the set or an explicitly
    allowlisted external anchor. Returns sorted (event_id, parent) pairs."""
    ids = {ev["id"] for ev in events}
    out = []
    for ev in sorted(events, key=lambda e: e["id"]):
        for parent in ev["parents"]:
            if parent not in ids and parent not in external_parents:
                out.append((ev["id"], parent))
    return out


# ------------------------------------------------- batch commit protocol

def batch_digest(members: list[dict]) -> str:
    """Digest over a batch's members: sorted ``(id, envelope hash)``
    pairs — the same basis as the ledger fingerprint, so it is
    order-insensitive and content-addressed."""
    h = hashlib.sha256()
    for eid, eh in sorted((m["id"], event_hash(m)) for m in members):
        h.update(f"{eid}:{eh}".encode())
        h.update(b"\x1f")
    return "sha256:" + h.hexdigest()


def _batch_id_of(ev: dict):
    payload = ev.get("payload")
    return payload.get("batch_id") if isinstance(payload, dict) else None


def committed_events(events: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split RAW scanned events into ``(committed, uncommitted)`` per the
    batch_commit protocol.

    Committed = every event with no batch claim, plus members and markers
    of VERIFIED batches. A batch verifies iff exactly one marker claims
    its id, the members claiming that id are complete (unique ids), the
    count matches, and the digest matches ``batch_digest``. Everything
    else stays on disk (append-only) but is invisible to replay,
    preflight, heads, and checkpoints — a crash mid-batch can therefore
    never surface a half-applied semantic unit (T4)."""
    markers: dict[str, list[dict]] = {}
    for ev in events:
        if ev.get("kind") == "batch_commit":
            markers.setdefault(_batch_id_of(ev) or "", []).append(ev)
    members_by_batch: dict[str, list[dict]] = {}
    for ev in events:
        bid = _batch_id_of(ev)
        if bid is not None and ev.get("kind") != "batch_commit":
            members_by_batch.setdefault(bid, []).append(ev)

    verified: set[str] = set()
    for bid, batch_markers in markers.items():
        if len(batch_markers) != 1:
            continue                    # zero handled below; 2+ = conflict
        marker = batch_markers[0]
        p = marker.get("payload") or {}
        members = members_by_batch.get(bid, [])
        ids = [m["id"] for m in members]
        if len(set(ids)) != len(ids):
            continue                    # duplicate member ids: unprovable
        if p.get("count") != len(members):
            continue                    # crash orphan or partial rewrite
        if p.get("digest") != batch_digest(members):
            continue                    # membership/content drift
        verified.add(bid)

    committed: list[dict] = []
    uncommitted: list[dict] = []
    for ev in events:
        bid = _batch_id_of(ev)
        ok = bid is None or bid in verified
        (committed if ok else uncommitted).append(ev)
    return committed, uncommitted


def purged_ids_from(events: list[dict]) -> frozenset[str]:
    """The purge tombstone set (§3.2 exception 2): every event id
    recorded by a ``purge_receipt``. Verify and append preflight treat
    these as sanctioned-absent parents — survivors parenting a purged
    event stay valid without editing their (hashed) parent lists."""
    out: set[str] = set()
    for ev in events:
        if ev.get("kind") != "purge_receipt":
            continue
        payload = ev.get("payload")
        if isinstance(payload, dict):
            ids = payload.get("purged_ids")
            if isinstance(ids, list):
                out.update(str(i) for i in ids if isinstance(i, str))
    return frozenset(out)


def heads_from_events(events) -> list[str]:
    """Event ids no other event references as a parent = current heads.

    Moved here from ledger.py (PLAN P9/D1): a pure function of the DAG
    vocabulary, needed by the writer (ledger), the checkpoint proof
    (projection), and the CLI summary alike."""
    ids: set[str] = set()
    referenced: set[str] = set()
    for ev in events:
        ids.add(ev["id"])
        referenced.update(str(p) for p in ev["parents"])
    return sorted(ids - referenced)