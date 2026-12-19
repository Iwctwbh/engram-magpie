"""Memory-search + memory-view assembly — the core under api/memory.py.

Layer contract (docs/design/layer-contract.md): Memory is the only
routinely visible layer — SQLite is drill-down and JSONL the audit floor.
The /memory endpoint assembles all three so the frontend can render the
descent memory rows → sqlite projection → raw ledger lines. Read-only
like every web endpoint.

Package freshness (PLAN P0-D): the baseline package is followed ONLY via
<derived>/packages/current.json (atomic pointer, never filename-order
guessing) and is checked against the CURRENT snapshot on every request.

    fresh    all baseline members still match; later nodes appear in hot
             view and journal/receipt-only changes do not force re-Dream
    stale    a rendered member changed or retired — the old baseline is
             NOT shown as current memory; degrade to the current full view
    missing  no current.json (dream never ran / derived root wiped)
    corrupt  pointer or package failed its own digest / JSON contract

Hot detection is content-addressed: a member whose current text hash
differs from the hash recorded in the package is hot even though its id
was absorbed (same-id update must never masquerade as absorbed, PLAN
gap 3).

Everything here is plain projection code over a leased snapshot: plain
dicts in, plain dicts out.  The FastAPI layer (api/memory.py) owns
routing, the query-char guard, and search-bus publication — passed in
as the ``publish`` callback so this module stays import-safe without
fastapi.
"""
from __future__ import annotations

from pathlib import Path

from engram.package import hot_view as _hot_view
from engram.package import package_state
from engram.query.analysis import RetrievalConfig
from engram.query.providers import fts_seed
from engram.tokenize import query_tokenizer

_DEDUP_CAP = 24
_LEDGER_CAP = 10
_ROWS_CAP = 50


def derived_adjudication(pkg: dict) -> dict:
    """Expose safe package decisions for the derived graph layer.

    The graph may show a decision and its source membership, but the
    decision is never projected into ``memory_nodes`` or ``memory_edges``.
    Keep this reader strict so a digest-valid package with an incomplete
    optional AI section cannot invent graph links.
    """
    package_id = pkg.get("id")
    out = {
        "package_id": package_id,
        "content_digest": pkg.get("content_digest"),
        "status": None,
        "model": None,
        "pending_count": 0,
        "decisions": [],
    }
    if not isinstance(package_id, str):
        return out
    rows = pkg.get("rows")
    if not isinstance(rows, list):
        return out
    members: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        values = row.get("membership")
        if isinstance(values, list):
            members.update(mid for mid in values if isinstance(mid, str))
    ai = pkg.get("ai_adjudication")
    if not isinstance(ai, dict):
        return out
    out["status"] = ai.get("status") if isinstance(ai.get("status"), str) else None
    out["model"] = ai.get("model") if isinstance(ai.get("model"), str) else None
    decisions = ai.get("decisions")
    if not isinstance(decisions, list):
        return out
    allowed = {"synthesize", "keep-disputed", "reject"}
    for item in decisions:
        if not isinstance(item, dict):
            continue
        item_id = item.get("item_id")
        action = item.get("action")
        reason = item.get("reason")
        source_ids = item.get("evidence_member_ids")
        if not isinstance(item_id, str) or not item_id.strip() or \
                action not in allowed or not isinstance(reason, str) or \
                not reason.strip() or not isinstance(source_ids, list):
            continue
        source_ids = [mid for mid in source_ids
                      if isinstance(mid, str) and mid in members]
        if not source_ids:
            continue
        synthesis = item.get("synthesized_text")
        if action == "synthesize" and \
                (not isinstance(synthesis, str) or not synthesis.strip()):
            continue
        resolved = action in {"synthesize", "reject"}
        out["decisions"].append({
            "item_id": item_id,
            "action": action,
            # A stable schema-3 decision has no per-decision outcome field.
            # `keep-disputed` is therefore conservatively pending: it may be
            # a real human-safe decision or a persisted failure placeholder.
            "state": "resolved" if resolved else "pending",
            "reason": reason,
            "evidence_member_ids": sorted(set(source_ids)),
            "synthesized_text": synthesis if isinstance(synthesis, str)
            else None,
        })
    out["decisions"].sort(key=lambda d: d["item_id"])
    out["pending_count"] = sum(
        1 for decision in out["decisions"] if decision["state"] == "pending")
    return out


def _member_cards(s, member_ids, *, scores=None, contributed=None,
                  matched=None) -> tuple[list[dict], int]:
    """Member明细 under a result card: the row-level semantics a card
    aggregates over. semantic -> per-member cosine vs the query plus the
    ``contributed`` flag (whose scores entered the top-2 aggregation);
    keyword -> matched flag per member. Every member is returned with
    full text — contribution decides presentation order/labels, never
    truncation. Texts come from the snapshot projection in bounded IN
    batches."""
    ids = list(dict.fromkeys(m for m in member_ids if isinstance(m, str)))
    texts: dict[str, str] = {}
    for start in range(0, len(ids), 500):
        batch = ids[start:start + 500]
        marks = ",".join("?" for _ in batch)
        texts.update({str(r[0]): str(r[1] or "")
                      for r in s.conn.execute(
                          f"SELECT memory_id, text FROM memory_nodes"
                          f" WHERE memory_id IN ({marks})", tuple(batch))})
    score_by_id = {mid: sc for sc, mid in scores or []}
    cards = []
    for mid in ids:
        entry = {"id": mid, "text": texts.get(mid, "")}
        if mid in score_by_id:
            entry["score"] = round(score_by_id[mid], 3)
            if contributed is not None:
                entry["contributed"] = mid in contributed
        if matched is not None:
            entry["matched"] = mid in matched
        cards.append(entry)
    if scores is not None:
        # scored members first, unscored (no vector) last; id-stable
        cards.sort(key=lambda c: (-c.get("score", 0.0), c["id"]))
    elif matched is not None:
        cards.sort(key=lambda c: (not c["matched"], c["id"]))
    return cards, len(ids)


def ledger_preview(snap, ledger_dir: Path) -> tuple[int, list[str]]:
    """(event line count, last _LEDGER_CAP raw lines) via schema v2
    ledger_locations point reads (review §13.3) — the old shape counted
    every chunk's lines on each /memory request (bounded memory but
    unbounded IO); now the projection answers from recorded offsets."""
    total = snap.event_count
    tail: list[str] = []
    rows = snap.conn.execute(
        "SELECT chunk, byte_offset FROM ledger_locations"
        " ORDER BY chunk DESC, line DESC LIMIT ?", (_LEDGER_CAP,)).fetchall()
    for chunk, offset in reversed(rows):
        try:
            with (Path(ledger_dir) / chunk).open("rb") as fh:
                fh.seek(offset)
                line = fh.readline().decode("utf-8", errors="replace")
        except OSError:
            continue
        tail.append(line.rstrip("\n"))
    return total, tail


def memory_search(s, *, ledger_dir: Path, derived, publish, q: str,
                  queries: list[str] | None = None,
                  mode: str = "keyword", limit: int = 8,
                  query_strategy: str = "trigram-or") -> dict:
    """Search the MEMORY layer the way a real agent would.

    keyword: phrase-first trigram FTS with bounded token OR fallback,
    hits mapped up to baseline rows via membership. semantic
    (member-top2-v1): each explicit query is embedded with the same
    instrument as the index (digest-guarded,
    Qwen3 queries carry the retrieval instruction), every SOURCE member
    scored by cosine, the card aggregating its top-2 member scores, and
    the calibrated two-parameter gate labelling results
    reliable/weak (query verdict: reliable/weak/none). Rows carry
    scope/type fields. Only a FRESH package is searched — stale
    baselines must not light up as if they were current memory (PLAN
    P0-D).  ``publish`` receives every successful result for the search
    history bus (bus copy slimmed: no member bodies, no trace).
    """
    ledger_dir = Path(ledger_dir)
    pkg, status, reason = package_state(ledger_dir, derived, s)
    if status != "fresh":
        return {"mode": mode, "query": q, "results": [],
                "package_status": status,
                "error": f"memory package is {status} ({reason}) —"
                         " re-run `engram dream` first"}

    rows = [r for r in pkg.get("rows", []) if isinstance(r, dict)]
    query_list = list(dict.fromkeys(
        item.strip() for item in (queries or [q]) if item and item.strip()))
    row_of: dict[str, int] = {}
    for i, r in enumerate(rows):
        for m in r.get("membership") or []:
            row_of[m] = i

    def _broadcast(out: dict) -> dict:
        # The SSE bus copy is SLIM: member bodies and the trace never
        # ride the broadcast (plan §7 — the live payload lighted remote
        # pages up with every member's full text). Remote pages keep the
        # result previews, scores, and confidence; re-running a search
        # (one click in the log) fetches full member detail. The HTTP
        # response keeps everything; the persisted history copy applies
        # its own ≤3-preview slimming on top.
        out["package_status"] = "fresh"
        out["layer"] = "memory"
        out.setdefault("queries", query_list)
        out.setdefault("query_strategy", query_strategy)
        if publish is None:
            return out
        bus = {k: v for k, v in out.items() if k != "trace"}
        if "results" in out:
            bus["results"] = [
                {k: v for k, v in r.items() if k not in ("members", "matched")}
                for r in out["results"]]
        published = publish(bus)
        out["seq"] = published["seq"]
        out["ts"] = published["ts"]
        return out

    if mode == "semantic":
        from engram.embed import EmbeddingIndex, load_index, member_rank
        from engram.query.retrieval import PROVIDER_WEIGHTS, RRF_K, make_trace

        idx = load_index(ledger_dir, derived)
        if idx is None:
            return {"mode": mode, "query": q, "results": [],
                    "confidence": "none",
                    "error": "no valid embedding index — run `engram dream`"
                             " first"}
        # P1-1.6 (review §11.3): the query instrument resolves from the
        # index's OWN recorded backend — no hardcoded Qwen3Backend. An
        # agent-backend index answers honestly ("offline Dream only")
        # instead of failing a digest check it was never going to pass.
        # P1 (plan r2): the Qwen3 provider embeds the query with the
        # official retrieval instruction (query_contract_version rides
        # the query cache key and the trace).
        index = EmbeddingIndex(idx)
        query_vectors = []
        for query_index, query_text in enumerate(query_list):
            qv, reason = index.query_vector(query_text)
            if qv is None:
                return {"mode": mode, "query": q, "queries": query_list,
                        "results": [], "confidence": "none",
                        "error": reason, "failed_query_index": query_index}
            query_vectors.append(qv)
        # P2/P3: members score individually (member-top2-v1), the card
        # aggregates top-2, and the calibrated two-parameter gate labels
        # every returned row reliable/weak — no fixed 0.45 anywhere.
        gate = member_rank.gate_params()
        unit = index.unit_vectors()
        per_query_ranked = [[] for _ in query_vectors]
        ranked = []          # (row_score, row_index, agg, member_scores, query_index)
        for i, row in enumerate(rows):
            best = None
            for query_index, qv in enumerate(query_vectors):
                scores = member_rank.member_scores(
                    qv, unit, row.get("membership") or [])
                if not scores:
                    continue
                agg = member_rank.aggregate_top2(scores)
                candidate = (agg["score"], -query_index, agg, scores, query_index)
                per_query_ranked[query_index].append(
                    (agg["score"], i, agg, scores, query_index))
                if best is None or candidate[:2] > best[:2]:
                    best = candidate
            if best is not None:
                row_score, _, agg, scores, query_index = best
                ranked.append((row_score, i, agg, scores, query_index))
        label_by_query_row = {}
        for query_ranked in per_query_ranked:
            query_ranked.sort(key=lambda t: (-t[0], t[1]))
            _, query_labels = member_rank.gate_rows(
                [t[0] for t in query_ranked],
                min_score=gate["min_score"], min_gap=gate["min_gap"])
            for item, label in zip(query_ranked, query_labels):
                label_by_query_row[(item[4], item[1])] = label
        ranked.sort(key=lambda t: (-t[0], t[1]))
        labels = [label_by_query_row[(t[4], t[1])] for t in ranked]
        verdict = ("reliable" if "reliable" in labels else
                   "weak" if labels else "none")
        shown = ranked[:limit]
        # P1-1.7 lineage: package-layer trace in the SAME contract as the
        # node-level entries — one provider (member-top2), RRF over its
        # ranks, ids explicitly in the "package-row" space
        w = PROVIDER_WEIGHTS["vector"]
        trace = make_trace(
            query=q, as_of=s.built_at, fingerprint=s.fingerprint,
            id_space="package-row",
            providers=[{"name": "member-top2", "weight": w,
                        "count": len(ranked),
                        "hits": [f"{pkg['id']}:{i}"
                                  for _, i, _, _, _ in shown]}],
            fused=[{"memory_id": f"{pkg['id']}:{i}",
                    "rrf": round(w / (RRF_K + rank), 6),
                    "why": [f"member-top2#{rank}", labels[rank - 1]],
                    "text": rows[i]["text"][:120],
                    "status": "active", "type": rows[i].get("type")}
                    for rank, (_, i, _, _, _) in enumerate(shown, start=1)],
            omitted={"count": max(0, len(ranked) - limit),
                     "reason": "limit" if len(ranked) > limit else None},
            params={"layer": "package",
                    "score_kind": member_rank.MEMBER_TOP2_KIND,
                    "w": member_rank.MEMBER_TOP2_W, "gate": gate,
                    "backend": idx.get("backend"),
                    "queries": query_list,
                    "query_aggregation": "max-member-top2-v1",
                    "query_contract_version": index.query_contract_version})
        sem_results = []
        for (row_score, i, agg, scores, query_index), confidence in zip(shown, labels):
            cards, total = _member_cards(
                s, rows[i].get("membership") or [],
                scores=scores, contributed=set(agg["contributed"]))
            sem_results.append({
                "row": i, "node_id": f"{pkg['id']}:{i}",
                "text": rows[i]["text"][:120],
                "scope": rows[i].get("scope"),
                "type": rows[i].get("type"),
                "score": round(row_score, 3),
                "score_kind": member_rank.MEMBER_TOP2_KIND,
                "best_member_id": agg["best_member_id"],
                "best_member_score": round(agg["best_member_score"], 3),
                "best_query_index": query_index,
                "best_query": query_list[query_index],
                "confidence": confidence,
                "matched": [],
                "members": cards,
                "members_total": total})
        reliable_hits = sum(
            item["confidence"] == "reliable" for item in sem_results)
        weak_hits = len(sem_results) - reliable_hits
        return _broadcast({"mode": mode, "query": q, "queries": query_list,
                           "confidence": verdict,
                           "hits": reliable_hits, "weak_hits": weak_hits,
                           "candidates": len(sem_results),
                           "trace": trace, "results": sem_results})

    # keyword: phrase-first FTS with bounded OR fallback, mapped up to rows
    hot_by_id = {item["id"]: item for item in _hot_view(pkg, s)}
    allowed = set(row_of) | set(hot_by_id)
    config = RetrievalConfig(strategy=query_strategy)
    tokenizer = query_tokenizer(query_strategy)
    hit_queries: dict[str, list[int]] = {}
    hits = []
    for query_index, query_text in enumerate(query_list):
        for memory_id in fts_seed(s.conn, query_text, allowed, 200,
                                  config=config, tokenizer_hook=tokenizer):
            if memory_id not in hit_queries:
                hits.append(memory_id)
                hit_queries[memory_id] = []
            hit_queries[memory_id].append(query_index)
    per_row: dict[int, list[str]] = {}
    for h in hits:
        i = row_of.get(h)
        if i is not None:
            per_row.setdefault(i, []).append(h)
    ranked = sorted(per_row.items(), key=lambda kv: (
        -len({qi for mid in kv[1] for qi in hit_queries[mid]}),
        -len(kv[1]), kv[0]))
    results = []
    for i, ms in ranked:
        cards, total = _member_cards(
            s, rows[i].get("membership") or [], matched=set(ms))
        matched_query_indexes = sorted({
            qi for mid in ms for qi in hit_queries[mid]})
        results.append({"row": i, "node_id": f"{pkg['id']}:{i}",
                        "text": rows[i]["text"][:120],
                        "scope": rows[i].get("scope"),
                        "type": rows[i].get("type"),
                        "score": len(ms), "matched": ms,
                        "matched_query_indexes": matched_query_indexes,
                        "matched_queries": [query_list[j]
                                            for j in matched_query_indexes],
                        "members": cards, "members_total": total})
    results.extend({"row": -1, "node_id": mid,
                    "text": hot_by_id[mid]["text"][:120],
                    "scope": hot_by_id[mid].get("scope"),
                    "type": hot_by_id[mid].get("type"),
                    "score": 1, "matched": [mid], "hot": True,
                    "matched_query_indexes": hit_queries[mid],
                    "matched_queries": [query_list[j]
                                        for j in hit_queries[mid]],
                    "members": [{"id": mid,
                                  "text": str(hot_by_id[mid]["text"]),
                                  "matched": True}],
                    "members_total": 1}
                   for mid in hits if mid in hot_by_id)
    results.sort(key=lambda item: (
        -len(item["matched_query_indexes"]),
        -item["score"], item["node_id"]))
    results = results[:limit]
    # P1-1.7: package-layer trace, same contract as the node entries —
    # fts provider provenance, fused items in the package-row id space
    from engram.query.retrieval import PROVIDER_WEIGHTS, RRF_K, make_trace

    w = PROVIDER_WEIGHTS["fts"]
    fused = []
    for rank, item in enumerate(results, start=1):
        why = ([f"fts#{hits.index(m) + 1}" for m in item["matched"][:3]]
               or (["hot"] if item.get("hot") else []))
        fused.append({"memory_id": item["node_id"],
                      "rrf": round(w / (RRF_K + rank), 6),
                      "why": why, "text": item["text"],
                      "status": "active", "type": item.get("type")})
    trace = make_trace(
        query=q, as_of=s.built_at, fingerprint=s.fingerprint,
        id_space="package-row",
        providers=[{"name": "fts", "weight": w, "count": len(hits),
                    "hits": [h for h in hits if h in row_of][:limit]}],
        fused=fused,
        omitted={"count": max(0, len(ranked) + len(hot_by_id) - len(results)),
                 "reason": "limit" if len(results) < len(ranked) else None},
        params={"layer": "package", "mode": "keyword",
                "queries": query_list, "query_strategy": query_strategy})
    return _broadcast({"mode": "keyword", "query": q,
                       "queries": query_list,
                       "query_strategy": query_strategy, "trace": trace,
                       "results": results})


def memory_view(s, *, ledger_dir: Path, derived, full: bool = False) -> dict:
    """Assemble the full three-layer /memory descent view."""
    ledger_dir = Path(ledger_dir)
    pkg, status, reason = package_state(ledger_dir, derived, s)

    dedup = s.conn.execute(
        "SELECT sample_text, cnt, member_ids FROM v_dedup "
        "ORDER BY cnt DESC, sample_text LIMIT ?", (_DEDUP_CAP,)).fetchall()
    node_count = s.conn.execute(
        "SELECT count(*) FROM memory_nodes"
        " WHERE status IN ('active','disputed')").fetchone()[0]
    resolutions = s.conn.execute(
        "SELECT ts, kind, target, reason FROM v_recent_resolutions"
        " LIMIT 10").fetchall()

    line_count, lines = ledger_preview(s, ledger_dir)

    if status == "fresh":
        all_rows = [r for r in pkg.get("rows", []) if isinstance(r, dict)]
        rows = all_rows if full else all_rows[:_ROWS_CAP]
        baseline = {k: pkg.get(k) for k in
                    ("id", "algorithm_version", "watermark", "event_count")}
        note = "dream 已吸收 — AI 例行只见本层;下钻是特殊需要"
        hot = _hot_view(pkg, s)
        if reason:
            note = f"{note} · {reason}"
        row_count = len(all_rows)
        watchlist = pkg.get("watchlist", [])
        derived_graph = derived_adjudication(pkg)
    else:
        # stale/missing/corrupt: NEVER present the old baseline as current
        # memory — degrade to the current full view and say why (P0-D)
        rows = [{"text": t, "level": lv, "membership": [mid]}
                for mid, lv, t in s.conn.execute(
                    "SELECT memory_id, level, text FROM memory_nodes"
                    " WHERE status IN ('active','disputed')"
                    " ORDER BY level, memory_id LIMIT ?", (-1 if full else _ROWS_CAP,))]
        baseline = None
        hot = []
        row_count = node_count
        watchlist = []
        status_note = {
            "stale": "dream 已过期 (baseline 成员已变化) — 显示当前全量"
                     "回退视图，重新运行 dream 后恢复 baseline",
            "missing": "dream 未运行 — 全量预览(baseline 缺位时的回退视图)",
            "corrupt": "package 损坏 — 全量回退视图；删除"
                       " packages/ 后重新运行 dream",
        }
        note = status_note.get(status, reason or "package unavailable")
        if reason:
            note = f"{note} · {reason}"
        derived_graph = None

    return {
        "available": status == "fresh",
        "package_status": status,
        "baseline": baseline,
        "note": note,
        "rows": rows,
        "row_count": row_count,
        "rows_truncated": row_count > len(rows),
        "hot": hot,
        "watchlist": watchlist,
        "derived": derived_graph,
        "resolutions": [dict(zip(("ts", "kind", "target", "reason"), r))
                        for r in resolutions],
        "sqlite": {
            "node_count": node_count,
            "dedup_count": len(dedup),
            "dedup": [{"text": r[0], "cnt": r[1],
                       "members": (r[2] or "").split(",")} for r in dedup],
        },
        "ledger": {
            "line_count": line_count,
            "lines": lines,
            "truncated": line_count > _LEDGER_CAP,
        },
    }
