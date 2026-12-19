"""Memory surface: the AI-facing FastAPI layer over the ledger.

View layer only: routing, the query-char guard, snapshot leasing, and
search-bus publication.  The assembly itself lives in
:mod:`engram_web.core.memory_search`; the durable search history in
:mod:`engram_web.core.search_history`.
"""
from __future__ import annotations

from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from engram.query.analysis import STRATEGIES, RetrievalConfig

from ..core.memory_search import memory_search as _search_core
from ..core.memory_search import memory_view as _view_core

router = APIRouter(prefix="/api")


@router.get("/memory/search")
def memory_search(request: Request, q: str, mode: str = "keyword",
                  limit: int = 8, broadcast: bool = True,
                  q_alt: Annotated[list[str] | None, Query()] = None,
                  query_strategy: str = "trigram-or"):
    """Search the MEMORY layer the way a real agent would.

    keyword: phrase-first trigram FTS with bounded OR fallback;
    semantic: ``q`` plus repeated ``q_alt`` values are independently
    embedded with the same instrument as the index, members scored then
    aggregated per card (``member-top2-v1``), and each card keeps its
    best query rather than adding incomparable cosine scores. Response contract is
    additive on the semantic payload: rows gain ``score_kind``,
    ``best_member_id``/``best_member_score``, ``confidence``
    (reliable|weak) and per-member ``contributed``; the payload gains a
    query-level ``confidence`` (reliable|weak|none) — keyword rows keep
    the legacy ``matched`` semantics untouched. Only a FRESH package is
    searched (PLAN P0-D) — assembly in
    ``core.memory_search.memory_search``."""
    queries = list(dict.fromkeys(
        item.strip() for item in (q, *(q_alt or []))
        if item and item.strip()))
    if not queries:
        out = {"mode": mode, "query": q, "results": []}
        if mode == "semantic":
            out["confidence"] = "none"
        return out
    if len(queries) > 6:
        raise HTTPException(status_code=400,
                            detail="at most 6 semantic/keyword queries are allowed")
    from ._deps import check_query_chars
    for item in queries:
        check_query_chars(item, RetrievalConfig().max_query_chars)
    if query_strategy not in STRATEGIES:
        raise HTTPException(status_code=400,
                            detail=f"unknown query strategy: {query_strategy}")
    # §13.2 lease: the snapshot (and its sqlite connection) stays pinned
    # for the whole handler however many refreshes land meanwhile
    with request.app.state.snapshots.lease() as s:
        return _search_core(
            s, ledger_dir=Path(request.app.state.ledger_dir),
            derived=getattr(request.app.state, "derived_root", None),
            publish=(request.app.state.search_bus.publish
                     if broadcast else None),
            q=queries[0], queries=queries, mode=mode, limit=limit,
            query_strategy=query_strategy)


@router.get("/memory")
def memory(request: Request, full: bool = False):
    # §13.2 lease: pin the snapshot for the whole assembly below
    with request.app.state.snapshots.lease() as s:
        return _view_core(
            s, ledger_dir=Path(request.app.state.ledger_dir),
            derived=getattr(request.app.state, "derived_root", None),
            full=full)
