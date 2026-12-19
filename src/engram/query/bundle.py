"""RetrievalBundle mechanics — typed graph expansion (per-relation
quotas, never leaving the allowed id set), score gates, MMR with a mandatory
set, and the token budget. Split from RetrievalService (§10.4/§12.4)."""
from __future__ import annotations

import sqlite3

from . import scoring
from .providers import _id_batches, _text_grams

# typed expansion quotas (review §10.4: every relation gets an
# INDEPENDENT budget per hop — expansion cannot flood through one kind)
EXPANSION_QUOTA = {"supersedes": 4, "derived_from": 4, "supports": 6,
                   "contradicts": 6, "related_to": 4}
EXPANSION_QUOTA_DEFAULT = 3


class BundleBuilder:
    """The bundle pipeline mechanics over one candidate set. Holds only the
    replayed connection and the as_of instant — no retrieval policy."""

    def __init__(self, conn: sqlite3.Connection, as_of):
        self.conn = conn
        self.as_of = as_of

    def _expand_one(self, node: str, allowed: set[str],
                    hop: int) -> list[tuple[str, str]]:
        """One best-first hop over typed directed edges. Policy per
        relation (review §10.3/§10.4): lineage relations follow old->new
        freely and allow a small explanation quota backwards;
        supports/contradicts traverse both ways with polarity kept;
        related_to is a low-authority filler. Edges whose far endpoint
        is outside `allowed` are NEVER traversed (T8)."""
        out: list[tuple[str, str]] = []
        rows = self.conn.execute(
            "SELECT src, dst, relation FROM memory_edges"
            " WHERE (src=? OR dst=?) ORDER BY relation, src, dst",
            (node, node)).fetchall()
        for src, dst, rel in rows:
            far = dst if src == node else src
            if far == node or far not in allowed:
                continue                # T8: scope/status gate holds
            entry = None
            if rel in ("supersedes", "derived_from"):
                # src = NEWER: node == dst means old -> new (forward)
                if src == far:
                    entry = f"{rel}:{far}(->current)"
                elif hop <= 1:
                    entry = f"{rel}:{far}(<-older)"
            elif rel in ("supports", "contradicts"):
                polarity = "+" if rel == "supports" else "-"
                entry = f"{rel}:{far}({polarity})"
            elif rel == "related_to" and hop <= 1:
                entry = f"related_to:{far}"
            if entry is not None:
                out.append((far, entry))
        return out

    def _conflict_groups(self, ids: list[str]) -> list[set[str]]:
        if not ids:
            return []
        groups: dict[str, set[str]] = {}
        for batch in _id_batches(self.conn, ids):
            marks = ",".join("?" for _ in batch)
            for key, mid in self.conn.execute(
                    f"SELECT semantic_key, memory_id FROM memory_nodes"
                    f" WHERE memory_id IN ({marks}) AND status='disputed'"
                    f" AND semantic_key IS NOT NULL", tuple(batch)):
                groups.setdefault(str(key), set()).add(str(mid))
        return [g for g in groups.values() if len(g) >= 2]

    def _gated_items(self, rows: dict[str, tuple],
                     candidates: dict[str, list[str]],
                     allowed: set[str]) -> list[dict]:
        ctx = scoring.load_scoring_context(self.conn, mode="live")
        row_by_id = {r[0]: r for r in ctx.rows}
        items: list[dict] = []
        for mid in sorted(candidates):
            if mid not in rows or mid not in allowed:
                continue
            row = row_by_id.get(mid)
            if row is None:
                continue
            s = scoring.score_row(row, ctx, self.as_of)
            if s["gate"]["status"] <= 0.0:
                continue                # score gate: not recallable
            mtype, text, status, level, scope = rows[mid]
            kinds = ctx.kinds_by_memory.get(mid, [])
            items.append({
                "memory_id": mid, "text": text, "status": status,
                "type": mtype, "level": level, "scope": scope,
                "authority": max([scoring.AUTHORITY_BY_KIND.get(x, 0.0)
                                  for x in kinds]
                                 + [scoring.AUTHORITY_FLOOR]),
                "evidence": kinds[:5],
                "score": s["score"],
                "why": candidates[mid][:6],
            })
        items.sort(key=lambda i: (-i["score"], i["memory_id"]))
        return items

    def _mmr(self, items: list[dict], mandatory: set[str],
             conflict_groups: list[set[str]], *, lam: float,
             limit: int) -> list[dict]:
        """MMR with a mandatory set: locked/explicit/conflict-group
        members are ALWAYS selected (T15: MMR never drops mandatory or
        one side of a conflict); the rest maximize
        score - lam * max-Jaccard(selected). Deterministic ties by id."""
        by_id = {i["memory_id"]: i for i in items}
        grams = {i["memory_id"]: _text_grams(i["text"]) for i in items}

        def sim(a: str, b: str) -> float:
            ga, gb = grams[a], grams[b]
            if not ga or not gb:
                return 0.0
            inter = len(ga & gb)
            return inter / (len(ga) + len(gb) - inter) if inter else 0.0

        selected: list[str] = []
        pool = {i["memory_id"] for i in items}
        # mandatory first (locked + explicit + pulled conflict groups)
        selected.extend(sorted(mandatory & pool))
        # any conflict group with a selected member joins WHOLE
        changed = True
        while changed:
            changed = False
            for group in conflict_groups:
                inside = group & set(selected) & pool
                missing = (group - set(selected)) & pool
                if inside and missing:
                    selected.extend(sorted(missing))
                    changed = True
        max_score = max((i["score"] for i in items), default=0.0) or 1.0
        while len(selected) < min(limit, len(items)):
            best_key, best_val = None, None
            for mid in sorted(pool - set(selected)):
                score = by_id[mid]["score"] / max_score
                redundancy = max((sim(mid, s) for s in selected),
                                 default=0.0)
                val = score - lam * redundancy
                if best_val is None or val > best_val + 1e-12:
                    best_key, best_val = mid, val
            if best_key is None:
                break
            selected.append(best_key)
        return [by_id[mid] for mid in selected]

    def _budget(self, chosen: list[dict], budget_tokens: int, *,
                mandatory=frozenset()) -> dict:
        """Token budget via the ONE shared context engine
        (PLAN-search-context-efficiency P1): full -> summary -> reference
        ladder, mandatory floor (mandatory items degrade but are never
        omitted), honest omission counts. Representation policy lives in
        ``query.context`` so ``bundle()`` and CLI search can never drift."""
        from .context import allocate_data_items, count_tokens

        protected = set()
        ids = {item["memory_id"] for item in chosen if item.get("memory_id") is not None}
        for batch in _id_batches(self.conn, ids):
            marks = ",".join("?" for _ in batch)
            protected.update(row[0] for row in self.conn.execute(
                f"SELECT memory_id FROM memory_nodes WHERE memory_id IN ({marks})"
                " AND source='user_explicit'", tuple(batch)))
        return allocate_data_items(chosen, budget_tokens,
                                   mandatory=mandatory, protected_ids=protected, counter=count_tokens)
