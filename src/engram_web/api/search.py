from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from engram.query.analysis import RetrievalConfig
from engram.query.context import ContextPackager, detail_payload
from engram.query.request import QueryContext
from engram.query.retrieval import RetrievalService

from ..core.retrieve import fts_hits
from ._deps import check_query_chars

router = APIRouter(prefix="/api")

# Engine raises ValueError past this bound; translate to a client error at
# the boundary instead of surfacing a 500 (review 2026-09-07 finding I3).
_MAX_QUERY_CHARS = RetrievalConfig().max_query_chars


def _packaged(snap, trace, q, budget_tokens, detail, max_results,
              allowed_ids=None, context=None):
    if detail not in ("compact", "full"):
        raise HTTPException(status_code=400,
                            detail="detail must be compact or full")
    packager = ContextPackager(snap.conn, as_of=context.as_of if context else snap.built_at)
    packed = packager.package(trace["fused"], query=q,
                              budget_tokens=budget_tokens, detail=detail,
                              max_results=max_results,
                              allowed_ids=allowed_ids)
    result = {"query": q, "markdown": packed["markdown"],
            "items": packed["items"], "envelope": packed["envelope"],
            "meta": {"fingerprint": snap.fingerprint}}
    if context is not None:
        result["context"] = context.metadata()
    return result


def _query_context(*, scope, validity, as_of, envelope, default_as_of, scope_prefix=None):
    """Filters belong to agent envelopes, not legacy visual/ghost payloads."""
    if not envelope and scope_prefix is not None:
        raise HTTPException(status_code=400, detail="scope_prefix requires envelope=true")
    if not envelope and (scope is not None or validity != "all" or as_of is not None):
        raise HTTPException(status_code=400,
                            detail="scope/validity/as_of require envelope=true")
    try:
        return QueryContext.from_inputs(scopes=scope, scope_prefixes=scope_prefix, validity=validity,
                                        as_of=as_of,
                                        default_as_of=None if validity == "at" else default_as_of)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/search")
def search(request: Request, q: str = Query(..., min_length=1),
           limit: int = 8, envelope: bool = False,
           budget_tokens: int = 800, detail: str = "compact",
           max_results: int = 4, broadcast: bool = True,
           query_strategy: str = "trigram-or",
           scope: Annotated[list[str] | None, Query()] = None,
           scope_prefix: Annotated[list[str] | None, Query()] = None,
           validity: str = "all", as_of: str | None = None):
    """Unified retrieval (P1-1.7): hard filters first, exact + FTS seed
    providers, RRF fusion over ranks — and the SAME RetrievalTrace
    contract as /api/retrieve and CLI search.

    ``envelope=true`` (plan P4) returns the budgeted context package —
    the same envelope as CLI ``--format json``: compact summaries/
    references inside ``budget_tokens``, full text only via ``/api/detail``.
    The legacy hit list (FTS order, ghost rows flagged) stays the default
    for the existing UI presentation. The animation-shaped hit list rides
    the broadcast bus as layer ``sqlite`` mode ``rrf`` (the agent-facing
    envelope path stays silent, matching CLI parity).

    Repeated ``scope`` values select exact namespaces; ``scope_prefix`` adds
    literal namespace roots and slash descendants to that explicit union on
    the envelope path. ``validity=at`` evaluates source validity intervals at
    timezone-aware ``as_of`` (default request time), not historical
    replay. Defaults retain all scopes and validity intervals."""
    with request.app.state.snapshots.lease() as snap:
        check_query_chars(q, _MAX_QUERY_CHARS)
        context = _query_context(scope=scope, scope_prefix=scope_prefix, validity=validity, as_of=as_of,
                                 envelope=envelope, default_as_of=snap.built_at)
        try:
            config = RetrievalConfig(strategy=query_strategy, validity_mode=context.validity)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        service = RetrievalService(snap.conn, fingerprint=snap.fingerprint,
                                   as_of=context.as_of, config=config)
        trace = service.retrieve(q, limit=max(limit, 1), scopes=context.scopes,
                                 scope_prefixes=context.scope_prefixes)
        if envelope:
            return _packaged(snap, trace, q, budget_tokens, detail,
                             max_results, service.allowed_ids(scopes=context.scopes,
                                                             scope_prefixes=context.scope_prefixes), context)
        ranked = {item["memory_id"]: item for item in trace["fused"]}
        hits = [item["memory_id"] for item in trace["fused"]]
        # ghost supplement: the service is hard-filtered to recallable ids;
        # the old UI also surfaced ghost FTS hits for descent — keep that
        # as a presentation-only tail, never ranked into the trace
        ghost_hits = [h for h in fts_hits(snap.conn, q, limit=limit)
                      if h not in ranked]
        node_map = snap.node_map()
        results = []
        for hid in hits:
            n = node_map.get(hid)
            if n:
                results.append({"id": hid, "text": n["text"],
                                "type": n["type"], "status": n["status"],
                                "score": n.get("score"),
                                "rrf": ranked[hid]["rrf"],
                                "why": ranked[hid]["why"],
                                "ghost": False})
        for i, hid in enumerate(ghost_hits):
            ghost = next((g for g in snap.ghosts if g["id"] == hid), None)
            if ghost:
                results.append({"id": hid, "text": ghost["text"],
                                "type": ghost["type"], "status": ghost["status"],
                                "score": ghost.get("score"),
                                "rrf": None,
                                "why": ["fts-ghost"],
                                "ghost": True})
        out = {"query": q, "results": results[:limit + len(ghost_hits)],
               "trace": trace,
               "meta": {"fingerprint": snap.fingerprint}}
    if broadcast:
        request.app.state.search_bus.publish({
            "layer": "sqlite", "mode": "rrf", "query": q.strip(),
            "query_strategy": query_strategy,
            "hits": len(out["results"])})
    return out


@router.get("/detail")
def detail(request: Request, id: str = Query(..., min_length=1),
           evidence: bool = False, edges: bool = False,
           lineage: bool = False):
    """ID-first drill-down (plan P4): full canonical source and evidence
    for ONE memory — no broad candidate generation, so expanding a
    compact envelope card costs one indexed lookup. ``evidence``/``edges``
    /``lineage`` opt into the respective sections."""
    with request.app.state.snapshots.lease() as snap:
        payload = detail_payload(snap.conn, id, evidence=evidence,
                                 edges=edges, lineage=lineage)
        if payload is None:
            raise HTTPException(status_code=404,
                                detail=f"no recallable memory {id!r}")
        payload["meta"] = {"fingerprint": snap.fingerprint}
        return payload
