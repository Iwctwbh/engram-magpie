"""RetrievalService — hard filters first (FIXED position, §10.4), then
seed providers, then RRF. The vector provider is an injected hook so this
module never imports the embedding stack (dependency boundary).

Mechanics live in ``providers`` (seed/fusion/trace) and ``bundle``
(BundleBuilder: expansion/MMR/budget); the legacy module surface is
re-exported below so existing callers and patch targets keep working.
"""
from __future__ import annotations

import math
import sqlite3
from datetime import UTC, datetime
from itertools import islice

from . import scoring
from .analysis import MAX_CANDIDATES, RetrievalConfig
from .bundle import EXPANSION_QUOTA, EXPANSION_QUOTA_DEFAULT, BundleBuilder
from .providers import (
    ID_SPACES,
    PROVIDER_WEIGHTS,
    RECALLABLE_STATUSES,
    RRF_K,
    _id_batches,
    exact_seed,
    fts_search,
    fts_seed,
    make_trace,
    recallable_node,
    rrf_fuse,
)

__all__ = [
    "EXPANSION_QUOTA",
    "EXPANSION_QUOTA_DEFAULT",
    "ID_SPACES",
    "PROVIDER_WEIGHTS",
    "RECALLABLE_STATUSES",
    "RRF_K",
    "RetrievalService",
    "exact_seed",
    "fts_search",
    "fts_seed",
    "make_trace",
    "recallable_node",
    "rrf_fuse",
]

class RetrievalService:
    """Hard filters first — FIXED position (§10.4) — then seed
    providers, then RRF. The vector provider is an injected hook
    (``callable(query, k, allowed) -> [(score, id)]``; the 1.6
    ``EmbeddingIndex.search`` satisfies it) so the core module never
    imports the embedding stack (dependency boundary)."""

    def __init__(self, conn: sqlite3.Connection, *,
                 fingerprint: str | None = None,
                 as_of=None, config: RetrievalConfig | None = None, tokenizer_hook=None,
                 candidate_hook=None):
        self.conn = conn
        self.fingerprint = fingerprint
        self.config = config or RetrievalConfig()
        self.tokenizer_hook = tokenizer_hook
        self.candidate_hook = candidate_hook
        self.as_of = (scoring.normalize_as_of(as_of)
                      if as_of is not None else datetime.now(UTC))

    # -- layer 0: hard filters -----------------------------------------
    def allowed_ids(self, *, statuses=RECALLABLE_STATUSES,
                    scopes: list[str] | None = None,
                    scope_prefixes: list[str] | tuple[str, ...] | None = None) -> set[str]:
        """The recallable id set. Status (and scope when given) gates
        live HERE, before any provider runs — providers receive the
        set and can only shrink, never widen, visibility (§11.4)."""
        from .request import normalize_scope_prefixes

        prefixes = normalize_scope_prefixes(scope_prefixes)
        marks = ",".join("?" for _ in statuses)
        args: tuple = tuple(statuses)
        where = f"status IN ({marks})"
        if prefixes:
            clauses = []
            if scopes:
                clauses.append(f"scope COLLATE BINARY IN ({','.join('?' for _ in scopes)})")
                args += tuple(scopes)
            for prefix in prefixes:
                # instr is literal and case-sensitive: %, _ and backslashes
                # have no wildcard meaning, unlike SQLite's default LIKE.
                clauses.append("(scope COLLATE BINARY = ? OR instr(scope, ?) = 1)")
                args += (prefix, prefix + "/")
            where += " AND (" + " OR ".join(clauses) + ")"
        elif scopes:
            where += f" AND scope IN ({','.join('?' for _ in scopes)})"
            args = args + tuple(scopes)
        if self.config.validity_mode == 'all':
            return {str(r[0]) for r in self.conn.execute(
                f'SELECT memory_id FROM memory_nodes WHERE {where}', args)}
        from ..domain.temporal import validity
        return {str(r[0]) for r in self.conn.execute(
            f"SELECT memory_id,valid_from,valid_until FROM memory_nodes WHERE {where}", args)
            if validity({'valid_from': r[1], 'valid_until': r[2]}, self.as_of)
            not in ('past', 'future')}

    # -- providers -------------------------------------------------------
    def _vector_hits(self, vector_hook, query: str, allowed: set[str],
                     limit: int, diagnostics: dict | None = None) -> list[str]:
        if vector_hook is None:
            return []
        try:
            raw_cap = MAX_CANDIDATES * 8
            pairs = list(islice(vector_hook(query, limit, set(allowed)), raw_cap + 1))
            input_capped = len(pairs) > raw_cap
            pairs = pairs[:raw_cap]
            valid = [(float(score), str(mid)) for score, mid in pairs
                     if math.isfinite(float(score)) and str(mid) in allowed]
            ordered = [mid for _, mid in sorted(valid, key=lambda p: (-p[0], p[1]))]
            unique = list(dict.fromkeys(ordered))
            if diagnostics is not None:
                diagnostics.update({"received": len(pairs), "filtered": len(pairs) - len(valid),
                                    "input_capped": input_capped,
                                    "duplicates": len(ordered) - len(unique),
                                    "truncated": max(0, len(unique) - limit)})
        except Exception:  # noqa: BLE001 — vector failure degrades to
            if diagnostics is not None:
                diagnostics["degraded_reason"] = "vector provider failed"
            return []      # exact+fts; §11.4 vector miss never hides hits
        return unique[:limit]

    def retrieve(self, query: str, *, limit: int = 20,
                 statuses=RECALLABLE_STATUSES,
                 scopes: list[str] | None = None,
                 scope_prefixes: list[str] | tuple[str, ...] | None = None,
                 vector_hook=None, k: float = RRF_K,
                 plan_fn=None, include_all_candidates: bool = False, exclude_ids=()) -> dict:
        """Run the skeleton pipeline and return a RetrievalTrace.

        ``plan_fn`` (P2-2.4, §12.1): an injected AI query-planner hook
        ``callable(query) -> plan dict``. The plan can only ADD extra
        seed providers (synonym rewrites via FTS, entity ids via exact)
        over a plan-narrowed allowance; the ORIGINAL query always stays
        a provider over the full hard-filtered set, so a bad or hostile
        plan can never hide deterministic hits. Any planner failure
        degrades to the plain deterministic path with the reason in
        ``params.planner``.

        ``include_all_candidates`` retains the bounded provider pools
        for bundle's mandatory/MMR selection. It does not increase any
        provider budget; normal callers still receive at most limit.
        """
        from . import planning
        from .request import normalize_scope_prefixes

        scope_prefixes = normalize_scope_prefixes(scope_prefixes)
        budgets = self.config.budgets(limit)
        if len(query.strip()) > self.config.max_query_chars:
            raise ValueError(f"query exceeds {self.config.max_query_chars} characters")
        allowed = self.allowed_ids(statuses=statuses, scopes=scopes, scope_prefixes=scope_prefixes)
        # An application's evidence boundary may only shrink visibility.
        allowed.difference_update(exclude_ids)
        plan, planner_block = planning.plan_query(query, plan_fn)
        providers: dict[str, list[str]] = {}
        seed_info: dict[str, dict] = {"fts": {}, "vector": {}}
        providers["exact"] = exact_seed(self.conn, query, allowed, budgets["exact"])
        providers["fts"] = fts_seed(self.conn, query, allowed, budgets["fts"],
                                     config=self.config, diagnostics=seed_info["fts"],
                                     tokenizer_hook=self.tokenizer_hook)
        providers["vector"] = self._vector_hits(vector_hook, query,
                                                allowed, budgets["vector"], seed_info["vector"])
        weights: dict[str, float] | None = None
        if self.candidate_hook is not None:
            budgets['auxiliary'] = 16
            seed_info['auxiliary'] = {}
            providers['auxiliary'] = self._vector_hits(self.candidate_hook, query,
                allowed, budgets['auxiliary'], seed_info['auxiliary'])
        if plan is not None:
            # extra providers run on a NARROWED allowance (types/scopes/
            # time from the plan intersect the hard-filtered set only) and
            # carry the base provider weight (rrf_fuse defaults to 1.0
            # for unknown names)
            narrowed = planning.narrowed_allowed(self.conn, allowed, plan)
            weights = dict(PROVIDER_WEIGHTS)
            for i, rewrite in enumerate(plan.get("rewrites", [])):
                key = f"fts+{i}"
                seed_info[key] = {}
                if len(rewrite.strip()) > self.config.max_query_chars:
                    providers[key] = []
                    seed_info[key]["degraded_reason"] = "planner rewrite exceeds query bound"
                else:
                    providers[key] = fts_seed(self.conn, rewrite, narrowed, budgets["fts"],
                                              config=self.config, diagnostics=seed_info[key],
                                              tokenizer_hook=self.tokenizer_hook)
                weights[key] = PROVIDER_WEIGHTS["fts"]
            for i, entity in enumerate(plan.get("entities", [])):
                key = f"exact+{i}"
                providers[key] = exact_seed(self.conn, entity, narrowed, budgets["exact"])
                weights[key] = PROVIDER_WEIGHTS["exact"]
        if self.config.family_cap:
            # At most one contribution per signal family, irrespective of
            # rewrite count. Keep the original provider lists in the trace.
            families = {}
            for name, hits in providers.items():
                family = name.split('+', 1)[0]
                scores = rrf_fuse({name: hits}, k=k, weights=weights)
                pool = families.setdefault(family, {})
                for mid, score in scores.items():
                    pool[mid] = max(pool.get(mid, 0.), score)
            fused_scores = {}
            for pool in families.values():
                for mid, score in pool.items():
                    fused_scores[mid] = fused_scores.get(mid, 0.) + score
        else:
            fused_scores = rrf_fuse(providers, k=k, weights=weights)
        ordered = sorted(fused_scores, key=lambda mid: (-fused_scores[mid], mid))
        node_rows = self._node_rows(ordered)
        pre_cap_count = len(ordered)
        if self.config.fusion_limit:
            protected = set(providers["exact"]) | {
                mid for mid, row in node_rows.items() if row[3] == "locked" or row[2] == "disputed"}
            kept_pool = protected | set(ordered[:max(0, self.config.fusion_limit - len(protected))])
            # Fill from nonprotected candidates without charging protected IDs twice.
            for mid in ordered:
                if len(kept_pool) >= max(self.config.fusion_limit, len(protected)):
                    break
                kept_pool.add(mid)
            ordered = [mid for mid in ordered if mid in kept_pool]
        fused: list[dict] = []
        provider_names = list(providers)
        ranks = {name: {mid: rank for rank, mid in enumerate(hits, 1)}
                 for name, hits in providers.items()}
        for mid in ordered:
            row = node_rows.get(mid)
            if row is None:
                continue               # hard-filtered after a provider race
            why = [f"{name}#{ranks[name][mid]}"
                   for name in provider_names
                   if mid in ranks[name]]
            fused.append({
                "memory_id": mid,
                "rrf": round(fused_scores[mid], 6),
                "why": why,
                "text": row[1],
                "type": row[0],
                "status": row[2],
                "level": row[3],
                "scope": row[4],
            })
        truncate = not include_all_candidates and limit and limit > 0
        kept = fused[:limit] if truncate else fused
        omitted = {"count": max(0, len(fused) - len(kept)),
                   "reason": "limit" if len(kept) < len(fused) else None}
        provider_meta = [
            {"name": name, "weight": PROVIDER_WEIGHTS.get(
                name.split("+", 1)[0], 1.0),
             "count": len(hits), "hits": hits,
             "budget": budgets[name.split("+", 1)[0]],
             "diagnostics": seed_info.get(name, {})}
            for name, hits in providers.items()]
        params = {"rrf_k": k, "limit": limit,
                  "statuses": list(statuses),
                  "scopes": list(scopes) if scopes else None,
                  "vector": vector_hook is not None}
        if scope_prefixes:
            params["scope_prefixes"] = list(scope_prefixes)
        params["retrieval_config"] = self.config.metadata()
        if self.candidate_hook is not None:
            params['auxiliary'] = {'version': 'candidate-hook/1', 'budget': 16,
                                   'weight': 1., 'family': 'auxiliary'}
        params["candidate_counts"] = {"fused": pre_cap_count, "after_fusion_cap": len(fused),
                                      "fusion_cap_removed": pre_cap_count - len(fused)}
        if include_all_candidates:
            params["include_all_candidates"] = True
        if plan_fn is not None:
            # trace-only (§12.2): model/prompt digests never reach the store
            params["planner"] = planner_block
            if plan is not None:
                params["planner"]["plan"] = {
                    key: plan[key] for key in plan
                    if key not in ("_dropped_unknown_keys",)}
        return make_trace(
            query=query, as_of=self.as_of, providers=provider_meta,
            fused=kept, omitted=omitted, fingerprint=self.fingerprint,
            params=params)

    def rerank(self, query: str, trace: dict, rerank_fn=None) -> dict:
        """Bounded AI rerank (P2-2.4, §12.2) over an EXISTING trace's
        permission-filtered fused items. Mutates and returns a copy of
        the trace: items carry ``mechanical_rank``/``ai_rank``/
        ``ai_reason``/``ai_kept`` (+ ``ai_forced`` for mandatory items
        the model dropped and got forced back), and ``params.reranker``
        records usage/degradation. Locked / user-explicit / disputed
        items can never be dropped. No hook → mechanical order, block
        says not-configured."""
        from . import planning

        items = [dict(item) for item in trace.get("fused", [])]
        mids = [item["memory_id"] for item in items]
        rows: dict[str, tuple] = {}
        if mids:
            marks = ",".join("?" for _ in mids)
            rows = {str(r[3]): (r[4], r[5], r[2])
                    for r in self.conn.execute(
                        f"SELECT type, text, status, memory_id, level,"
                        f" source FROM memory_nodes WHERE memory_id"
                        f" IN ({marks})", tuple(mids))}
        reranked, block = planning.apply_rerank(query, items, rerank_fn,
                                                rows)
        out = dict(trace)
        out["fused"] = reranked
        out["params"] = {**(trace.get("params") or {}),
                         "reranker": block}
        return out

    def _node_rows(self, mids: list[str]) -> dict[str, tuple]:
        rows = {}
        for batch in _id_batches(self.conn, mids):
            marks = ",".join("?" for _ in batch)
            rows.update({str(r[3]): (r[0], r[1], r[2], r[4], r[5])
                         for r in self.conn.execute(
                             f"SELECT type, text, status, memory_id, level, scope"
                             f" FROM memory_nodes WHERE memory_id IN ({marks})", tuple(batch))})
        return rows

    # -- P2-2.2: typed expansion + MMR + token budget -> RetrievalBundle

    def bundle(self, query: str, *, limit: int = 12,
               budget_tokens: int = 2000,
               statuses=RECALLABLE_STATUSES,
               scopes: list[str] | None = None,
               scope_prefixes: list[str] | tuple[str, ...] | None = None,
               vector_hook=None, mandatory_ids: tuple[str, ...] = (),
               expand_hops: int = 2, mmr_lambda: float = 0.3,
               k: float = RRF_K) -> dict:
        """The unified RetrievalBundle (review §10.4 pipeline / §12.4).

        hard filters (fixed) -> seed providers + RRF -> typed best-first
        expansion (per-relation quotas and directions, NEVER leaving the
        allowed id set - T8 scope isolation) -> score gates -> MMR with
        a mandatory set (locked + explicit ids; disputed conflict groups
        enter together) -> token budget (exact/summary/reference modes +
        omission counts) -> bundle + trace.
        """
        from .request import normalize_scope_prefixes

        scope_prefixes = normalize_scope_prefixes(scope_prefixes)
        allowed = self.allowed_ids(statuses=statuses, scopes=scopes, scope_prefixes=scope_prefixes)
        builder = BundleBuilder(self.conn, self.as_of)
        trace = self.retrieve(query, limit=limit, statuses=statuses,
                              scopes=scopes, scope_prefixes=scope_prefixes,
                              vector_hook=vector_hook, k=k,
                              include_all_candidates=True)
        candidates: dict[str, list[str]] = {}
        for item in trace["fused"]:
            candidates.setdefault(item["memory_id"], list(item["why"]))
        for mid in sorted(set(mandatory_ids) & allowed):
            candidates.setdefault(mid, ["explicit:mandatory"])

        # -- typed expansion (T8: edges never leave `allowed`) ----------
        if expand_hops > 0:
            frontier = sorted(candidates)
            for hop in range(1, expand_hops + 1):
                if not frontier:
                    break
                used: dict[str, int] = {}
                next_frontier: list[str] = []
                for node in frontier:
                    for mid, entry in builder._expand_one(node, allowed,
                                                       hop=hop):
                        rel = entry.split(":", 1)[0]
                        cap = EXPANSION_QUOTA.get(rel,
                                                  EXPANSION_QUOTA_DEFAULT)
                        if used.get(rel, 0) >= cap:
                            continue    # per-relation budget exhausted
                        used[rel] = used.get(rel, 0) + 1
                        if mid not in candidates:
                            candidates[mid] = [entry]
                            next_frontier.append(mid)
                        elif entry not in candidates[mid]:
                            # graph evidence about an ALREADY-candidate
                            # node (seed or earlier hop) still belongs
                            # in its why — polarity/direction must be
                            # visible even when the edge did not
                            # introduce the node
                            candidates[mid].append(entry)
                frontier = next_frontier

        # -- score gates + node facts ------------------------------------
        rows = self._node_rows(sorted(candidates))
        locked = {mid for mid, r in rows.items() if r[3] == "locked"}
        mandatory = locked | {m for m in mandatory_ids
                              if m in allowed and m in rows}
        # disputed conflict groups: same semantic_key, both recallable
        conflict_groups = builder._conflict_groups(
            [m for m in rows if m in allowed])
        for group in conflict_groups:
            if group & set(candidates):
                mandatory |= group & set(rows)

        items = builder._gated_items(rows, candidates, allowed)
        chosen = builder._mmr(items, mandatory, conflict_groups,
                           lam=mmr_lambda, limit=limit)
        final = builder._budget(chosen, budget_tokens, mandatory=mandatory)
        bundle = {
            "query": query,
            "as_of": trace["as_of"],
            "scope": list(scopes) if scopes else None,
            "items": final["items"],
            "conflict_groups": [sorted(g) for g in conflict_groups
                                if g & {i["memory_id"] for i in final["items"]}],
            "omitted": final["omitted"],
            "fingerprint": self.fingerprint,
            "trace": trace,
        }
        if scope_prefixes:
            bundle["scope_prefixes"] = list(scope_prefixes)
        return bundle

