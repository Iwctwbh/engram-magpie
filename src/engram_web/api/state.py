from __future__ import annotations

from fastapi import APIRouter, Request

from ..core.snapshot import Snapshots

router = APIRouter(prefix="/api")


@router.get("/state")
def state(request: Request):
    snap: Snapshots = request.app.state.snapshots
    s = snap.get()
    return {
        "meta": {"fingerprint": s.fingerprint,
                 "state_hash": s.state_hash,
                 "event_count": s.event_count,
                 "built_at": s.built_at},
        "nodes": s.nodes,
        "ghosts": s.ghosts,
        "edges": s.edges,
    }


@router.get("/health")
def health(request: Request):
    snap: Snapshots = request.app.state.snapshots
    s = snap.get()
    return {"ok": True, "fingerprint": s.fingerprint,
            "event_count": s.event_count,
            "read_only": True,
            "version": request.app.state.server_version}
