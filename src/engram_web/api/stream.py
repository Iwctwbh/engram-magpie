"""SSE stream: ledger change notifications with event details.

Change detection is NOT per client anymore (review §13.1 / P0-0.5): one
app-level LedgerWatcher stats the chunks and performs the single refresh
per change; every SSE client subscribes to that bus. Clients therefore
add ZERO ledger scans — N browsers still cost one stat() round per poll
interval — and a scan racing an append is retried silently by the watcher
instead of being broadcast as a fake error. The stream still reports each
new event — kind, ts, actor, and which memory it touches — so the
frontend can play the entrance choreography. Any writer that lands on
disk is seen here; writes do not need to go through the server.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from engram.paths import packages_dir

from ..core.run_records import event_detail as _event_detail

router = APIRouter(prefix="/api")

_POLL_S = 0.5
_HEARTBEAT_S = 15.0


def _derived_token(request: Request) -> str:
    """Content token for the atomically published Dream pointer."""
    ledger_dir = Path(request.app.state.ledger_dir)
    derived_root = getattr(request.app.state, "derived_root", None)
    current = packages_dir(ledger_dir, derived_root) / "current.json"
    if not current.is_file():
        return "missing"
    return "sha256:" + hashlib.sha256(current.read_bytes()).hexdigest()


@router.get("/stream")
async def stream(request: Request):
    snapshots = request.app.state.snapshots
    search_bus = request.app.state.search_bus
    watcher = request.app.state.watcher

    async def gen():
        # §13.2 lease: this generator outlives many refreshes, so it holds
        # an explicit lease on its current snapshot and re-leases on every
        # generation swap — the connection cannot be closed mid-stream.
        # EVERYTHING after the acquire sits inside try/finally: an early
        # raise (first query, subscribe, ...) must still release the lease
        snap = snapshots.acquire(snapshots.refresh())
        queue: asyncio.Queue | None = None
        try:
            last_ids = {row[0] for row in snap.conn.execute(
                "SELECT event_id FROM memory_events")}
            # start at the bus head: no replay of past searches to a refreshed
            # page (light-up belongs to live searches, not to history)
            last_search_seq = search_bus.head_seq()
            last_derived = _derived_token(request)
            queue = watcher.subscribe()
            yield f"event: hello\ndata: {json.dumps({'fingerprint': snap.fingerprint, 'event_count': snap.event_count})}\n\n"
            beat = 0.0
            while True:
                if await request.is_disconnected():
                    return
                # one wait serves both cadences: watcher messages (ledger
                # changes) arrive instantly; their absence paces the cheap
                # search-bus / derived-token polls at _POLL_S
                try:
                    message = await asyncio.wait_for(queue.get(), _POLL_S)
                except TimeoutError:
                    message = None
                beat += _POLL_S
                for s in search_bus.take(last_search_seq):
                    last_search_seq = s["seq"]
                    yield _sse("search", s)
                try:
                    derived_now = _derived_token(request)
                except OSError as exc:
                    derived_now = f"error:{exc}"
                if derived_now != last_derived:
                    last_derived = derived_now
                    yield _sse("derived_changed", {"token": derived_now})
                if message is not None and message[0] == "snapshot":
                    # the watcher refreshed BEFORE notifying, so get() is
                    # already the new generation
                    current = snapshots.get()
                    if current.fingerprint != snap.fingerprint:
                        # pin the NEW generation BEFORE releasing the old:
                        # release-first would double-release the old lease
                        # from `finally` when the acquire loses a race with
                        # a concurrent refresh retiring+reclaiming `current`
                        for _attempt in range(5):
                            try:
                                new_snap = snapshots.acquire(current)
                                break
                            except RuntimeError:
                                # retired between get() and acquire; re-read
                                current = snapshots.get()
                        else:
                            raise RuntimeError(
                                "could not lease the live snapshot")
                        snapshots.release(snap)
                        snap = new_snap
                        ids = {row[0] for row in snap.conn.execute(
                            "SELECT event_id FROM memory_events")}
                        fresh = sorted(ids - last_ids)
                        last_ids = ids
                        details = []
                        if fresh:
                            for ev_id, kind, ts, actor, payload_json \
                                    in snap.conn.execute(
                                        f"SELECT event_id, kind, ts, actor,"
                                        f" payload_json FROM memory_events"
                                        f" WHERE event_id IN"
                                        f" ({','.join('?' * len(fresh))})",
                                        tuple(fresh)):
                                details.append(_event_detail(
                                    ev_id, kind, ts, actor, payload_json))
                        yield _sse("appended", {
                            "fingerprint": snap.fingerprint,
                            "events": details})
                elif message is not None and message[0] == "error":
                    # persistent failure only — the watcher swallows
                    # mid-append transients by design
                    yield _sse("error", {"detail": message[1],
                                         "fingerprint": snap.fingerprint})
                elif beat >= _HEARTBEAT_S:
                    beat = 0.0
                    yield _sse("heartbeat", {"fingerprint": snap.fingerprint})
        finally:
            snapshots.release(snap)
            if queue is not None:
                watcher.unsubscribe(queue)

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache",
                                      "X-Accel-Buffering": "no"})


def _sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


@router.get("/log/history")
def log_history(request: Request, events: int = 30):
    """Hydration for the log panel after a page refresh.

    searches: the persisted search trail (memory + sqlite layers) from the
    bus; events: the last ledger events from the projection. Log-only by
    contract — the caller fills its log, never lights the graph up."""
    with request.app.state.snapshots.lease() as snap:
        rows = snap.conn.execute(
            "SELECT event_id, kind, ts, actor, payload_json FROM memory_events"
            " ORDER BY rowid DESC LIMIT ?", (max(1, min(events, 100)),)
        ).fetchall()
    rows.reverse()
    return {
        "searches": request.app.state.search_bus.history(20),
        "events": [_event_detail(*r) for r in rows],
    }
