"""Seed providers + RRF fusion + the shared trace constructor — the
mechanical layer under RetrievalService (hard filters hold the FIXED first
position; providers can only shrink visibility, never widen it, §11.4)."""
from __future__ import annotations

import math
import sqlite3

from .analysis import RetrievalConfig, analyze, like_literal, quote_phrase

RECALLABLE_STATUSES = ("active", "disputed")

RRF_K = 60.0                    # TREC-standard constant
# auxiliary = the opt-in experimental candidate_hook family: a prototype
# signal enters fusion BELOW the deterministic providers, never at exact's
# authority level (review 2026-09-07 finding M1).
PROVIDER_WEIGHTS = {"exact": 1.0, "fts": 0.9, "vector": 0.9, "auxiliary": 0.5}

# id space of trace items: "memory" (node-level entries) or
# "package-row" (the /api/memory/search package layer)
ID_SPACES = ("memory", "package-row")

def _text_grams(text: str) -> set[str]:
    """Character 2/3-grams per token for MMR redundancy (CJK-aware,
    mirroring the derived similarity view's tokenizer)."""
    import re

    grams: set[str] = set()
    for token in re.findall(r"[0-9a-z\u3040-\u30ff\u3400-\u9fff]+",
                            str(text).lower()):
        if len(token) <= 2:
            grams.add(token)
            continue
        for i in range(len(token) - 1):
            grams.add(token[i:i + 2])
            if i + 3 <= len(token):
                grams.add(token[i:i + 3])
    return grams


def rrf_fuse(provider_hits: dict[str, list[str]], *,
             weights: dict[str, float] | None = None,
             k: float = RRF_K) -> dict[str, float]:
    """Fuse per-provider ORDERED id lists: ``rrf(id) = Σ_p w_p /
    (k + rank_p(id))`` with 1-based ranks.

    Only each provider's ORDER matters — raw scores are not an input,
    which is exactly the T15 scale-invariance property. Deterministic:
    ties break by memory_id at the caller.
    """
    if not math.isfinite(k) or k < 0:
        raise ValueError("RRF k must be finite and nonnegative")
    weights = weights or PROVIDER_WEIGHTS
    fused: dict[str, float] = {}
    for name, hits in provider_hits.items():
        w = float(weights.get(name, 1.0))
        if not math.isfinite(w) or w < 0:
            raise ValueError("RRF weights must be finite and nonnegative")
        for rank, mid in enumerate(dict.fromkeys(hits), start=1):
            fused[str(mid)] = fused.get(str(mid), 0.0) + w / (k + rank)
    return fused


def make_trace(*, query: str, as_of, providers: list[dict], fused: list[dict],
               omitted: dict, fingerprint: str | None = None,
               params: dict | None = None, id_space: str = "memory") -> dict:
    """The ONE trace constructor every entry shares (P1-1.7): same
    shape from CLI, web endpoints and the package layer, so a result
    can be replayed and audited wherever it came from."""
    if id_space not in ID_SPACES:
        raise ValueError(f"unknown id space {id_space!r}")
    return {
        "query": query,
        "as_of": as_of if isinstance(as_of, str) else as_of.isoformat(),
        "fingerprint": fingerprint,
        "id_space": id_space,
        "params": params or {},
        "providers": providers,
        "fused": fused,
        "omitted": omitted,
    }


def _id_batches(conn: sqlite3.Connection, ids, reserved: int = 0):
    size = min(900, conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - reserved)
    if size < 1:
        raise ValueError("SQLite variable limit is too small for a retrieval query")
    ordered = sorted(ids)
    for start in range(0, len(ordered), size):
        yield ordered[start:start + size]


def _allowed_rows(conn: sqlite3.Connection, sql: str, args: tuple,
                  allowed: set[str], limit: int) -> list[tuple]:
    """Filter each disjoint ID partition in SQL BEFORE its local LIMIT.

    Each query returns (memory_id, rank), ordered by rank then ID. The
    global top-k is contained in the union of partition top-k lists:
    a row below local k already has k globally better rows. FTS ranks
    share the same corpus statistics across all partitions.

    Bounded IN lists respect this connection's variable limit, without
    requiring JSON1, temporary tables, connection mutation or writes to
    a read-only projection. Negative limits keep SQLite's unlimited
    convention; zero returns nothing. SQL is an internal template only.
    """
    if not allowed or limit == 0:
        return []
    rows = []
    for batch in _id_batches(conn, allowed, reserved=len(args) + 1):
        marks = ",".join("?" for _ in batch)
        rows.extend(conn.execute(sql.format(allowed=marks), (*args, *batch, limit)))
    rows.sort(key=lambda r: (r[1], str(r[0])))
    return rows[:limit] if limit > 0 else rows


def _allowed_topk(conn: sqlite3.Connection, sql: str, args: tuple,
                  allowed: set[str], limit: int) -> list[str]:
    return [str(r[0]) for r in _allowed_rows(conn, sql, args, allowed, limit)]


def fts_seed(conn: sqlite3.Connection, q: str, allowed: set[str],
             limit: int = 64, *, config: RetrievalConfig | None = None,
             diagnostics: dict | None = None, tokenizer_hook=None) -> list[str]:
    """Trigram FTS with LIKE fallback, HARD-FILTERED to ``allowed``
    (the recallable id set). Shared by the service and the web
    animation path so the two never diverge on what a "hit" is."""
    q = q.strip()
    config = config or RetrievalConfig()
    analysis = analyze(q, config, tokenizer_hook)
    info = {"analysis": analysis, "phrase_count": 0, "expanded_count": 0,
            "floor_removed": 0, "fts_unavailable": False}
    if diagnostics is not None:
        diagnostics.update(info)
    if not q or not allowed:
        return []
    hits = []
    if len(q) >= 3:
        try:
            hits = _allowed_topk(
                conn,
                "SELECT memory_id, rank FROM memory_fts WHERE memory_fts MATCH ?"
                " AND memory_id IN ({allowed}) ORDER BY rank, memory_id LIMIT ?",
                (quote_phrase(q),), allowed, limit)
        except sqlite3.OperationalError:
            info["fts_unavailable"] = True
    if not hits:
        hits = _allowed_topk(
            conn, "SELECT memory_id, 0 FROM memory_nodes WHERE text LIKE ? ESCAPE '\\'"
            " AND memory_id IN ({allowed}) ORDER BY memory_id LIMIT ?",
            (like_literal(q),), allowed, limit)
    info["phrase_count"] = len(hits)
    # Literal matches are retained first. Expansion only fills the remaining
    # provider budget, so a tokenizer/floor never hides a literal match.
    terms = analysis["terms"]
    expanded = []
    if terms and (limit < 0 or len(hits) < limit):
        long = [t for t in terms if len(t) >= 3]
        short = [t for t in terms if len(t) < 3]
        if long:
            try:
                rows = _allowed_rows(
                    conn, "SELECT memory_id, rank FROM memory_fts WHERE memory_fts MATCH ?"
                    " AND memory_id IN ({allowed}) ORDER BY rank, memory_id LIMIT ?",
                    (" OR ".join(quote_phrase(t) for t in long),), allowed, limit)
                best = -float(rows[0][1]) if rows else 0.
                expanded = [str(mid) for i, (mid, rank) in enumerate(rows)
                            if i == 0 or -float(rank) >= best * config.relative_floor]
                info["floor_removed"] = len(rows) - len(expanded)
            except sqlite3.OperationalError:
                info["fts_unavailable"] = True
                short = terms  # bounded literal OR when FTS is absent
        if short:
            # rank is negative match-count; no comparison to BM25. This pool
            # follows the ranked FTS pool and shares its final provider cap.
            expressions = ["(text LIKE ? ESCAPE '\\')" for _ in short]
            score = "- (" + " + ".join(expressions) + ")"
            expanded += _allowed_topk(
                conn, f"SELECT memory_id, {score} AS rank FROM memory_nodes"
                " WHERE rank < 0 AND memory_id IN ({allowed})"
                " ORDER BY rank, memory_id LIMIT ?",
                tuple(like_literal(t) for t in short), allowed, limit)
    merged = list(dict.fromkeys([*hits, *expanded]))
    merged = merged[:limit] if limit >= 0 else merged
    info["expanded_count"] = len(merged) - len(hits)
    if diagnostics is not None:
        diagnostics.update(info)
    return merged


def exact_seed(conn: sqlite3.Connection, q: str, allowed: set[str],
               limit: int = 8) -> list[str]:
    """Exact id or semantic_key match (the strongest provider: no
    ranking model involved, the caller NAMED what it wants)."""
    q = q.strip()
    if not q or not allowed:
        return []
    marks = ",".join("?" for _ in RECALLABLE_STATUSES)
    return _allowed_topk(
        conn, f"SELECT memory_id, 0 FROM memory_nodes WHERE (memory_id=? OR"
        f" semantic_key=?) AND status IN ({marks})"
        " AND memory_id IN ({allowed}) ORDER BY memory_id LIMIT ?",
        (q, q, *RECALLABLE_STATUSES), allowed, limit)


def fts_search(conn, query: str, limit: int) -> list[tuple]:
    """Plain trigram-FTS listing for the `recall` CLI — the historical
    behavior (`search` is the unified RetrievalService path). Query-layer
    home so the CLI never writes SQL."""
    match = '"' + query.replace('"', '""') + '"'
    return conn.execute(
        "SELECT f.memory_id, n.type, n.level, n.status, n.scope, n.text"
        " FROM memory_fts f JOIN memory_nodes n ON n.memory_id = f.memory_id"
        " WHERE memory_fts MATCH ? AND n.status IN (?, ?)"
        " ORDER BY rank LIMIT ?",
        (match, *RECALLABLE_STATUSES, limit)).fetchall()


def recallable_node(conn, memory_id: str):
    """(scope, semantic_key) of a recallable node, or None — the `update`
    CLI's only direct read, kept in the query layer."""
    return conn.execute(
        "SELECT scope, semantic_key FROM memory_nodes WHERE memory_id=?"
        " AND status IN ('active','disputed')",
        (memory_id,)).fetchone()


