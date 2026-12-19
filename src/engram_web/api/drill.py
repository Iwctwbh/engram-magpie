from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request

from ..core.drill import drill

router = APIRouter(prefix="/api")


@router.get("/drill/{memory_id}")
def drill_route(request: Request, memory_id: str):
    with request.app.state.snapshots.lease() as snap:
        data = drill(snap, memory_id, request.app.state.ledger_dir)
    if data is None:
        raise HTTPException(status_code=404,
                            detail=f"unknown memory {memory_id!r}")
    return data
