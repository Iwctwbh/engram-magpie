from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from engram.query.analysis import RetrievalConfig

from ..core.retrieve import retrieve
from ._deps import check_query_chars

router = APIRouter(prefix="/api")

_MAX_QUERY_CHARS = RetrievalConfig().max_query_chars


@router.get("/retrieve")
def retrieve_route(request: Request, q: str, mode: str = "bfs",
                   hops: int = 6, decay: float = 0.62,
                   floor: float = 0.2, limit: int = 12, broadcast: bool = True,
                   envelope: bool = False, budget_tokens: int = 800,
                   detail: str = "compact", max_results: int = 4,
                   query_strategy: str = "trigram-or",
                   scope: Annotated[list[str] | None, Query()] = None,
                   scope_prefix: Annotated[list[str] | None, Query()] = None,
                   validity: str = "all", as_of: str | None = None):
    """Deterministic spreading activation. BFS -> waves; DFS -> path.

    The search rides the broadcast bus (compact record: layer/mode/query/
    hops/hits) so other pages can light up and the log panel can recall it
    — the full animation payload is never persisted, remote pages re-run
    the search themselves.

    ``envelope=true`` (plan P4) skips the animation payload and returns
    the budgeted context package (same envelope as CLI ``--format json``)
    for agent/tool callers; the legacy animation shape stays the default
    for the UI. Explicit ``scope``/``scope_prefix``/``validity``/``as_of`` filters require
    ``envelope=true`` and share /api/search's current-projection contract."""
    if not q or not q.strip():
        raise HTTPException(status_code=400, detail="q is required")
    check_query_chars(q, _MAX_QUERY_CHARS)
    with request.app.state.snapshots.lease() as snap:
        # P1-1.7: the SAME RetrievalTrace contract as /api/search and CLI
        # search — seeds provenance (exact/fts providers + RRF) for the
        # animation's starting frontier; the spreading itself stays a
        # deterministic pure function of the snapshot
        from engram.query.retrieval import RetrievalService

        from .search import _packaged, _query_context

        context = _query_context(scope=scope, scope_prefix=scope_prefix, validity=validity, as_of=as_of,
                                 envelope=envelope, default_as_of=snap.built_at)
        try:
            config = RetrievalConfig(strategy=query_strategy, validity_mode=context.validity)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        service = RetrievalService(snap.conn, fingerprint=snap.fingerprint,
                                   as_of=context.as_of, config=config)
        trace = service.retrieve(q.strip(), limit=limit, scopes=context.scopes,
                                 scope_prefixes=context.scope_prefixes)
        if envelope:
            return _packaged(snap, trace, q.strip(), budget_tokens,
                             detail, max_results,
                             service.allowed_ids(scopes=context.scopes,
                                                 scope_prefixes=context.scope_prefixes), context)
        out = retrieve(snap, q.strip(), mode=mode, hops=hops, decay=decay,
                       floor=floor, limit=limit)
        out["meta"] = {"fingerprint": snap.fingerprint,
                       "state_hash": snap.state_hash}
        out["trace"] = trace
    if broadcast:
        request.app.state.search_bus.publish({
            "layer": "sqlite", "mode": mode, "query": q.strip(),
            "hops": hops, "query_strategy": query_strategy,
            "hits": len(out.get("ranked", []))})
    return out
