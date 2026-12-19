"""Dream candidate builder (v1) — the pure construction half of the legacy
``engram.dream`` module: clustering, structural gates, package body."""
from __future__ import annotations

from pathlib import Path

import numpy as np

from .. import embed as embed_mod
from .. import semantic_input
from ..domain.codec import canonical_json, content_sha256
from ..fingerprints import memory_state_hash_of
from ..l2_contract import item_id as l2_item_id
from ..replay import replay
from . import runtime
from .thresholds import (
    _LEVEL_ORDER,
    _RULE_LIKE,
    ALGORITHM_VERSION,
    BAND_LO,
    FLOOR,
    FULL_SCAN_MAX,
    TH_MERGE,
    K,
)


def _node_state_hash(node: dict) -> str:
    return memory_state_hash_of(node)


def _min_pair(table, members: list[int]) -> float:
    """Min pairwise cosine inside a candidate group (P0-0.4: computed via
    the pair table, never a full-matrix slice)."""
    if len(members) < 2:
        return 1.0
    return min(table.pair(a, b)
               for idx, a in enumerate(members) for b in members[idx + 1:])


def _dominant(nodes: list[dict], members: list[int], field: str) -> str:
    """Most common field value; alphabetic tie-break for determinism."""
    values = [(nodes[i][field] or "general") for i in members]
    return max(sorted(set(values)), key=values.count)


def _structural_gate(left: dict, right: dict) -> tuple[bool, str | None]:
    """Conservative L0 guard before a high cosine may auto-merge facts."""
    if left["type"] != right["type"]:
        return False, "type mismatch requires L2 review"
    if (left.get("scope") or "general") != (right.get("scope") or "general"):
        return False, "scope mismatch requires L2 review"
    if left["type"] in _RULE_LIKE:
        if left.get("semantic_key") != right.get("semantic_key"):
            return False, "rule-like semantic_key mismatch"
        if embed_mod.content_hash(left["text"]) != \
                embed_mod.content_hash(right["text"]):
            return False, "non-identical rule-like text requires L2 review"
    return True, None


def _cluster(nodes: list[dict], cos,
             pairs: list[tuple[int, int]]) -> tuple[list[list[int]], list[dict]]:
    """Greedy constrained clustering over candidate edges, weight-desc.

    Joins are constrained: a join only happens when every pairwise cosine
    in the resulting group stays ≥ θ_merge. Pairs inside the uncertainty
    band become watchlist entries — the advisory path to L2 adjudication.

    ``cos`` is a pair lookup (embed.CosineTable) or a legacy dense matrix
    (wrapped automatically) — clustering never needs the full N×N matrix
    (review §11.1 / P0-0.4).
    """
    table = cos if hasattr(cos, "pair") else embed_mod.CosineTable(
        dense=np.asarray(cos))
    groups: list[list[int]] = []
    watchlist: list[dict] = []
    for a, b in sorted(pairs, key=lambda p: -table.pair(p[0], p[1])):
        c = table.pair(a, b)
        compatible, structural_reason = _structural_gate(nodes[a], nodes[b])
        if not compatible:
            if c >= BAND_LO:
                watchlist.append({"members": [nodes[a]["id"], nodes[b]["id"]],
                                  "min_cos": round(c, 3),
                                  "reason": structural_reason})
            continue
        if c < TH_MERGE:
            if c >= BAND_LO:
                watchlist.append({"members": [nodes[a]["id"], nodes[b]["id"]],
                                  "min_cos": round(c, 3),
                                  "reason": "similarity inside uncertainty"
                                            f" band [{BAND_LO}, {TH_MERGE})"})
            continue
        ga = next((g for g in groups if a in g), None)
        gb = next((g for g in groups if b in g), None)
        if ga is not None and gb is not None:
            if ga is gb:
                continue
            merged = ga + gb
            if _min_pair(table, merged) >= TH_MERGE:
                groups.remove(ga)
                groups.remove(gb)
                groups.append(merged)
        elif ga is not None or gb is not None:
            g = ga if ga is not None else gb
            x = b if ga is not None else a
            if _min_pair(table, g + [x]) >= TH_MERGE:
                g.append(x)
        else:
            groups.append([a, b])
    return groups, watchlist


# ------------------------------------------------------- pure candidate

def select_candidate_pairs(vecs, ids):
    """Embedding candidate strategy — one selection shared by Dream's
    candidate builder and DeepDream's similarity audit: exact all-pairs up
    to FULL_SCAN_MAX, deterministic top-k beyond. The full N×N cosine
    matrix is NEVER materialized on the blocked path. Returns
    ``(strategy_name, pairs, CosineTable)``."""
    vecs = np.asarray(vecs, dtype=np.float32)
    n = len(ids)
    if n <= FULL_SCAN_MAX:
        cos = embed_mod.cosine_matrix(vecs)
        table = embed_mod.CosineTable(dense=cos)
        pairs = {(i, j) for i in range(n) for j in range(i + 1, n)
                 if cos[i][j] >= FLOOR}
        return "exact-all-pairs", pairs, table
    pairs, pair_cos = embed_mod.topk_neighbor_pairs(vecs, K, FLOOR,
                                                    ids=list(ids))
    table = embed_mod.CosineTable(unit=embed_mod.unit_rows(vecs),
                                  seed=pair_cos)
    return f"deterministic-top-{K}", pairs, table


def build_candidate(ledger_dir: Path, *, backend: str | None = None,
                    derived: str | Path | None = None,
                    progress=None, manifest=None) -> dict:
    """Build the candidate package + L2 request over ONE input set.

    ``ledger_dir`` is normally the run's frozen copy (PLAN-deepdream §2:
    禁止构建期间更新 current.json — this function writes nothing except
    the shared vector cache under the LIVE derived root, which is
    content-addressed and inert until a publish names it). Returns
    everything a publish needs; no pointer is touched here.
    """
    report = progress or (lambda stage, percent: None)
    lines = runtime.ledger_lines(ledger_dir)

    report("replay", 5)
    conn, meta = replay(Path(ledger_dir))
    try:
        from ..scheduling import semantic_input_events
        baseline_input_ids = semantic_input_events(conn)
        validity_by_id = {r[0]: {'valid_from': r[1], 'valid_until': r[2]}
                          for r in conn.execute('SELECT memory_id,valid_from,valid_until FROM memory_nodes')}

        nodes = semantic_input.recallable_nodes(conn)
        n = len(nodes)

        # vector index: backend-agnostic cache; built by the configured
        # backend (qwen3-gguf locally, or the agent file protocol) when stale.
        # derived_override pins the cache to the LIVE derived root even though
        # the input is the frozen copy — the cache is keyed by content, so
        # frozen and live inputs share it safely.
        report("embedding", 20)
        index = embed_mod.ensure_index(
            ledger_dir, [x["id"] for x in nodes], [x["text"] for x in nodes],
            backend=backend, derived_override=derived)
        vecs = np.asarray(index["vec"], dtype=np.float32)

        # Candidate generation (P0-0.4): exact all-pairs stays the strategy at
        # personal-memory scale (a 256×256 float32 matrix is 256KB); above it, blocked
        # top-k keeps peak memory O(block×N). Cluster gates read cosines through
        # the same table the selection seeded.
        report("candidates", 45)
        candidate_strategy, pairs, table = select_candidate_pairs(
            vecs, [x["id"] for x in nodes])

        rows: list[dict] = []
        watchlist: list[dict] = []
        merged_groups = 0
        grouped: set[int] = set()
        readings: list[dict] = []

        report("cluster", 60)
        groups, wl_pairs = _cluster(nodes, table, sorted(pairs))
        watchlist.extend(wl_pairs)
        for w in wl_pairs:
            readings.append({"members": w["members"], "min_cos": w["min_cos"],
                             "decision": "band"})

        for group in groups:
            merged_groups += 1
            grouped.update(group)
            min_cos = _min_pair(table, group)
            # most central member = max mean pairwise cosine (first max wins,
            # matching the previous argmax over the dense sub-matrix)
            means = [float(np.mean([table.pair(i, j) for j in group if j != i]))
                     for i in group]
            rep = group[int(np.argmax(means))]
            levels = [nodes[i]["level"] for i in group]
            counts = {t: sum(1 for i in group if nodes[i]["text"] == t)
                      for t in {nodes[i]["text"] for i in group}}
            # the row title must not hide members: enumerate distinct texts
            # (deterministic; prose synthesis stays L2's job). rep recorded
            # separately for provenance.
            title = " ≡ ".join(sorted(counts)) if len(counts) > 1 \
                else next(iter(counts))
            rows.append({
                "text": title,
                "rep": nodes[rep]["text"],
                "level": min(levels, key=lambda l: _LEVEL_ORDER.get(l, 9)),
                "scope": _dominant(nodes, group, "scope"),
                "type": _dominant(nodes, group, "type"),
                "membership": [nodes[i]["id"] for i in group],
                "membership_hashes": {nodes[i]["id"]:
                                      embed_mod.content_hash(nodes[i]["text"])
                                      for i in group},
                "membership_state_hashes": {nodes[i]["id"]:
                                             _node_state_hash(nodes[i])
                                             for i in group},
                "counts": counts,
                "disputed": False})
            readings.append({"members": [nodes[i]["id"] for i in group],
                             "min_cos": round(min_cos, 3),
                             "decision": "merge"})

        # every unmerged node keeps its own row (L0 coverage by construction)
        for i, nd in enumerate(nodes):
            if i not in grouped:
                rows.append({"text": nd["text"], "level": nd["level"],
                             "scope": nd["scope"] or "general",
                             "type": nd["type"],
                             "membership": [nd["id"]],
                             "membership_hashes":
                                 {nd["id"]: embed_mod.content_hash(nd["text"])},
                             "membership_state_hashes":
                                 {nd["id"]: _node_state_hash(nd)},
                             "counts": {nd["text"]: 1},
                             "disputed": any(nd["id"] in w["members"]
                                             for w in watchlist)})
        rows.sort(key=lambda r: (_LEVEL_ORDER.get(r["level"], 9), r["text"]))

        report("coverage", 75)
        absorbed = {m for r in rows for m in r["membership"]}
        locked = {nd["id"] for nd in nodes if nd["level"] == "locked"}
        explicit = {nd["id"] for nd in nodes
                    if nd["source"] == "user_explicit"}
        locked_dropped = sorted(locked - absorbed)
        explicit_dropped = sorted(explicit - absorbed)
        if locked_dropped or explicit_dropped or len(absorbed) != n:
            raise AssertionError(
                "L0 coverage failed:"
                f" locked={locked_dropped}, explicit={explicit_dropped},"
                f" covered={len(absorbed)}/{n}")
        hot = [{"id": nd["id"], "text": nd["text"], "status": nd["status"]}
               for nd in nodes if nd["id"] not in absorbed]

        # ---- package: semantic identity, with full ledger provenance kept in
        # the run manifest.  A journal/retry/publish event may increase the
        # snapshot watermark but must leave this package byte-identical.
        semantic_algorithm = {
            "algorithm_version": f"{ALGORITHM_VERSION}+{index['digest']}",
            "embedding_model": index["model"],
            "embedding_digest": index["digest"],
            "candidate_strategy": candidate_strategy,
            "k": K,
            "floor": FLOOR,
            "theta_merge": TH_MERGE,
            "band": [BAND_LO, TH_MERGE],
            "semantic_input_schema": semantic_input.SEMANTIC_INPUT_SCHEMA,
        }
        semantic_digest = semantic_input.semantic_input_digest(
            conn, semantic_algorithm)
        semantic_contexts = semantic_input.member_contexts(conn)
        semantic_states = {
            mid: semantic_input.digest(context)
            for mid, context in semantic_contexts.items()
        }
        pkg_body = {
            "schema_version": 3,
            "algorithm_version": f"{ALGORITHM_VERSION}+{index['digest']}",
            "semantic_algorithm": semantic_algorithm,
            "semantic_input_digest": semantic_digest,
            "embedding": {
                "backend": index["backend"],
                "model": index["model"],
                "model_digest": index["digest"],
                "manifest_digest": index.get("manifest_digest"),
            },
            "rows": rows,
            "watchlist": watchlist,
            "gates": {
                "l0": {"nodes": n, "covered": len(absorbed),
                       "locked": len(locked),
                       "locked_dropped": len(locked_dropped),
                       "explicit_user": len(explicit),
                       "explicit_user_dropped": len(explicit_dropped)},
                "l1": {"k": K, "floor": FLOOR, "theta_merge": TH_MERGE,
                       "band": [BAND_LO, TH_MERGE],
                       "candidate_strategy": candidate_strategy,
                       "candidate_pairs": len(pairs),
                       "possible_pairs": n * (n - 1) // 2,
                       "model": index["model"],
                       "model_digest": index["digest"],
                       "readings": readings},
                "l2": "skipped (v1: no LLM renderer)",
            },
            "ledger_unchanged": True,
        }
        for row in rows:
            row["membership_semantic_hashes"] = {
                mid: semantic_states[mid] for mid in row["membership"]
                if mid in semantic_states
            }
        content_digest = content_sha256(pkg_body)
        pkg = dict(pkg_body)
        pkg["id"] = pkg_id = f"baseline-{content_digest[7:19]}"
        pkg["content_digest"] = content_digest

        # L2 adjudication request: the engine never calls out.  The request and
        # response are derived artifacts; accepting a result as a source memory
        # is a separate explicit user action outside Dream.
        l2 = None
        if watchlist:
            parent: dict[str, str] = {}

            def find(x: str) -> str:
                parent.setdefault(x, x)
                while parent[x] != x:
                    parent[x] = parent[parent[x]]
                    x = parent[x]
                return x

            for w in watchlist:
                a, b = w["members"][0], w["members"][1]
                parent[find(a)] = find(b)
            node_by_id = {nd["id"]: nd for nd in nodes}
            text_by_id = {mid: nd["text"] for mid, nd in node_by_id.items()}
            items: dict[str, dict] = {}
            for w in watchlist:
                key = find(w["members"][0])
                it = items.setdefault(key, {"members": set(), "pairs": []})
                it["members"].update(w["members"])
                it["pairs"].append(w)
            l2 = {
                "request_version": 1,
                "projection_state_hash": meta['state_hash'],
                "package": pkg_id,
                "package_content_digest": content_digest,
                # This is request provenance/freshness context.  It is not part
                # of the semantic package identity and may change on journal
                # activity without changing the package bytes.
                "ledger_fingerprint": meta["ledger_fingerprint"],
                "semantic_input_digest": semantic_digest,
                "algorithm_version": pkg["algorithm_version"],
                "freshness_precondition":
                    "apply only while every referenced membership_state_hash"
                    " still matches the replayed ledger",
                "policy_checklist": [
                    "no locked memory demoted or dropped",
                    "no explicit user statement dropped",
                    "synthesized text fully supported by its source members",
                    "adjudication evidence cites every source member",
                ],
                "items": [{
                    "item_id": l2_item_id(it["members"]),
                    "members": sorted(it["members"]),
                    "texts": {m: text_by_id[m] for m in sorted(it["members"])},
                    "membership_state_hashes": {
                        m: _node_state_hash(node_by_id[m])
                        for m in sorted(it["members"])
                    },
                    "membership_semantic_hashes": {
                        m: semantic_states[m] for m in sorted(it["members"])
                    },
                    "evidence_context": [
                        semantic_contexts[m]
                        for m in sorted(it["members"])
                    ],
                    "relationship_context": sorted(
                        {
                            canonical_json(edge)
                            for m in sorted(it["members"])
                            for edge in semantic_contexts[m]["edges"]
                        }
                    ),
                    "readings": it["pairs"],
                    "options": [
                        ("synthesize — merge the meaning as a derived"
                         " adjudication artifact; source memories stay intact"),
                        "keep-disputed — no action, coexistence is acceptable",
                        ("reject — record the rejected association in the"
                         " derived run result"),
                    ],
                } for it in items.values()],
                "response_schema": {
                    "type": "object",
                    "required": ["package", "package_content_digest",
                                 "decisions"],
                    "properties": {
                        "package": {"const": pkg_id},
                        "package_content_digest": {"const": content_digest},
                        "decisions": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "required": ["item_id", "action", "reason",
                                             "evidence_member_ids"],
                                "properties": {
                                    "item_id": {"type": "string"},
                                    "action": {"enum": ["synthesize",
                                                        "keep-disputed",
                                                        "reject"]},
                                    "reason": {"type": "string",
                                               "minLength": 1},
                                    "evidence_member_ids": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                        "minItems": 1,
                                        "uniqueItems": True,
                                    },
                                    "synthesized_text": {"type": ["string",
                                                                   "null"]},
                                },
                                "additionalProperties": False,
                            },
                        },
                    },
                    "additionalProperties": False,
                },
                "how_to_respond":
                    "Return the constrained JSON response to the run; Dream"
                    " stores verified adjudication artifacts separately and"
                    " never appends AI output or supersedes source memories."
                    " If a human later accepts a result as memory, use the"
                    " separate explicit memory-write workflow with provenance.",
            }
            from ..domain.temporal import cluster_window
            from ..l2_contract import upgrade_request
            for item in l2['items']:
                item['validity'] = {mid: validity_by_id[mid] for mid in item['members']}
                item['time_window_advisory'] = cluster_window(list(item['validity'].values()))
            l2 = upgrade_request(l2)

        if manifest is not None:
            manifest.update(
                versions={
                    "algorithm": pkg["algorithm_version"],
                    "embedding_model": index["model"],
                    "embedding_digest": index["digest"],
                    "embedding_backend": index["backend"],
                },
                input={**manifest.load().get("input", {}),
                       "ledger_fingerprint": meta["ledger_fingerprint"],
                       "state_hash": meta["state_hash"],
                       "event_count": int(meta["event_count"]),
                       "semantic_input_digest": semantic_digest,
                       "semantic_input_event_ids": baseline_input_ids},
                candidate={"rows": len(rows), "merged_groups": merged_groups,
                           "watchlist": len(watchlist), "hot": len(hot),
                           "nodes": n, "package": pkg_id,
                           "content_digest": content_digest,
                           "candidate_strategy": candidate_strategy},
                gates={"passed": True, "l0": pkg_body["gates"]["l0"],
                       "l1_summary": {k: v for k, v in
                                      pkg_body["gates"]["l1"].items()
                                      if k != "readings"}})

        return {"pkg": pkg, "l2": l2, "rows": len(rows),
                "merged_groups": merged_groups, "watchlist_count": len(watchlist),
                "hot": len(hot), "lines": lines, "nodes": n}
    finally:
        conn.close()
