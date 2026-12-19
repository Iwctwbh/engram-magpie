"""Search-history privacy controls (review §13.4).

Explicit opt-in/opt-out for persisting search trails, a retention
horizon, and a user-invoked clear — all over DERIVED artifacts only.
The ledger stays untouched: these endpoints mutate files under
``<derived>/history/`` and nothing else, so the web surface remains
institutionally read-only toward the truth (§13.5 boundary preserved).
"""
from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/history")


class HistorySettings(BaseModel):
    mode: Literal["full", "anonymous", "off"]
    retention_days: int = Field(ge=1, le=3650)


def _bus(request: Request):
    return request.app.state.search_bus


@router.get("/settings")
def get_settings(request: Request) -> dict:
    bus = _bus(request)
    cfg = bus.settings()
    return {**cfg, "day_folders": len(bus._day_folders())}


@router.post("/settings")
def post_settings(request: Request, body: HistorySettings) -> dict:
    bus = _bus(request)
    try:
        return bus.set_settings(body.mode, body.retention_days)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/clear")
def clear_history(request: Request) -> dict:
    """Wipe persisted SEARCH history (day folders only; dream-run
    archives under the same root survive) and reset the live trail."""
    return {"removed_days": _bus(request).clear()}
