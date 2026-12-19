from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, Request

from engram.query.analysis import RetrievalConfig

from ..core.ledger_search import ledger_search as _search_core
from ._deps import check_query_chars

router = APIRouter(prefix="/api")

_MAX_QUERY_CHARS = RetrievalConfig().max_query_chars


@router.get("/ledger/search")
def ledger_search_route(request: Request, q: str = "", limit: int = 20,
                        broadcast: bool = True, cursor: str | None = None):
    """Raw JSONL-layer search — the audit floor under memory/sqlite.

    Substring over committed ledger lines via the ledger_locations point
    index. Empty ``q`` is BROWSE mode: the newest committed lines, no
    filter — the jsonl tab's one-card-per-line default face. Only a real
    query rides the broadcast bus as layer ``jsonl`` (browsing is not a
    search — it must not spam the log panel)."""
    check_query_chars(q, _MAX_QUERY_CHARS)
    parsed_cursor = None
    if cursor:
        try:
            chunk, line = cursor.rsplit(":", 1)
            parsed_cursor = (chunk, int(line))
            if not chunk or parsed_cursor[1] < 1:
                raise ValueError
        except ValueError as exc:
            from fastapi import HTTPException
            raise HTTPException(400, "invalid ledger cursor") from exc
    with request.app.state.snapshots.lease() as snap:
        out = _search_core(snap, Path(request.app.state.ledger_dir),
                           q.strip(), limit, parsed_cursor)
        out["meta"] = {"fingerprint": snap.fingerprint,
                       "state_hash": snap.state_hash}
    if broadcast and q.strip():
        request.app.state.search_bus.publish({
            "layer": "jsonl", "mode": "raw", "query": q.strip(),
            "hits": out["hits"]})
    return out
