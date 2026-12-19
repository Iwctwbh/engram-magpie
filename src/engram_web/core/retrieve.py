"""Deterministic spreading-activation retrieval — the animation contract.

Pure function over a snapshot: same fingerprint + same query -> byte-identical
steps. The server computes WHAT happened (waves / path); the browser is only
a player. BFS renders as expanding waves, DFS as a traveling path with
flashed side branches.
"""
from __future__ import annotations

import sqlite3


def fts_hits(conn: sqlite3.Connection, q: str, limit: int = 5) -> list[str]:
    """Trigram FTS with LIKE fallback for short/phrase queries."""
    q = q.strip()
    if not q:
        return []
    if len(q) >= 3:
        try:
            rows = conn.execute(
                "SELECT memory_id FROM memory_fts WHERE memory_fts MATCH ?"
                " ORDER BY rank LIMIT ?", (f'"{q.replace(chr(34), "")}"',
                                           limit)).fetchall()
            hits = [r[0] for r in rows]
            if hits:
                return hits
        except sqlite3.OperationalError:
            pass
    like = f"%{q}%"
    rows = conn.execute(
        "SELECT memory_id FROM memory_nodes WHERE status IN"
        " ('active','disputed') AND text LIKE ?"
        " ORDER BY memory_id LIMIT ?", (like, limit)).fetchall()
    return [r[0] for r in rows]


def _ranked_entry(nid: str, activation: float, depth: int, why: str,
                  node_map: dict) -> dict:
    node = node_map.get(nid, {})
    score = float(node.get("score") or 0.0)
    return {
        "id": nid,
        "activation": round(activation, 4),
        "score": score,
        "fused": round(activation * (0.5 + score), 4),
        "depth": depth,
        "why": why,
        "type": node.get("type"),
        "text": node.get("text"),
    }


def retrieve(snap, q: str, mode: str = "bfs", hops: int = 6,
             decay: float = 0.62, floor: float = 0.2,
             limit: int = 12) -> dict:
    hops = max(1, min(int(hops), 12))
    decay = max(0.05, min(float(decay), 0.95))
    floor = max(0.0, min(float(floor), 0.9))
    mode = mode if mode in ("bfs", "dfs") else "bfs"

    seed_ids = fts_hits(snap.conn, q)
    node_map = snap.node_map()
    seeds = []
    for i, sid in enumerate(seed_ids):
        if sid not in node_map:
            continue                      # ghost hit: not recallable
        act = max(1.0 - 0.15 * i, 0.4)
        seeds.append(_ranked_entry(sid, act, 0, "seed", node_map))

    result = {
        "mode": mode,
        "query": q,
        "params": {"hops": hops, "decay": decay, "floor": floor},
        "seeds": seeds,
        "steps": [],
        "path": [],
        "branches": [],
        "ranked": [],
        "omitted": False,
    }
    if not seeds:
        result["omitted"] = len(seed_ids) > 0   # hits existed, all ghosts
        return result

    activation = {s["id"]: s["activation"] for s in seeds}

    def spread(frontier: list[str], wave: int) -> tuple[list[str], list[dict], list[str]]:
        """One BFS wave: light edges, return (next_frontier, lit_edges, touched)."""
        next_frontier: list[str] = []
        edges: list[dict] = []
        touched: list[str] = []
        for nid in frontier:
            for nb, meta in snap.neighbors(nid):
                if nb == nid:
                    continue
                next_act = activation[nid] * decay * (0.5 + 0.5 * float(meta["weight"]))
                if next_act < floor:
                    continue
                edges.append({"src": nid, "dst": nb, "wave": wave,
                              "layer": meta["layer"],
                              "relation": meta["relation"],
                              "weight": meta["weight"]})
                if next_act > activation.get(nb, 0.0) + 1e-9:
                    activation[nb] = next_act
                    if nb not in next_frontier:
                        next_frontier.append(nb)
                    if nb not in touched:
                        touched.append(nb)
        return next_frontier, edges, touched

    if mode == "bfs":
        frontier = [s["id"] for s in seeds]
        touched_at: dict[str, int] = {s["id"]: 0 for s in seeds}
        for wave in range(1, hops + 1):
            frontier, edges, touched = spread(frontier, wave)
            if not edges:
                break
            for nid in touched:
                touched_at.setdefault(nid, wave)
            result["steps"].append({
                "wave": wave,
                "nodes": [{"id": nid, "activation": round(activation[nid], 4)}
                          for nid in touched],
                "edges": edges,
            })
            if not frontier:
                break
        result["ranked"] = sorted(
            (_ranked_entry(nid, act, touched_at.get(nid, 0),
                           "seed" if nid in {s["id"] for s in seeds}
                           else f"wave {touched_at.get(nid, '?')}", node_map)
             for nid, act in activation.items()),
            key=lambda r: (-r["fused"], r["id"]))[:limit]
        result["omitted"] = len(activation) > limit
    else:
        # DFS: greedily walk the strongest unvisited neighbor from the top
        # seed; side branches are recorded and flashed, not walked.
        start = seeds[0]["id"]
        visited = {start}
        path = [{"id": start, "activation": activation[start],
                 "via": None}]
        branches: list[dict] = []
        current = start
        for _ in range(hops):
            cands = [(float(m["weight"]) * (0.5 + float(
                        node_map.get(nb, {}).get("score") or 0.0)), nb, m)
                     for nb, m in snap.neighbors(current) if nb not in visited]
            cands.sort(key=lambda t: (-t[0], t[1]))
            if not cands:
                break
            for score_key, nb, m in cands[1:3]:
                branches.append({"from": current, "to": nb,
                                 "layer": m["layer"],
                                 "relation": m["relation"]})
            _best_w, best, meta = cands[0]
            activation[best] = max(
                activation.get(best, 0.0),
                activation[current] * decay * (0.5 + 0.5 * float(meta["weight"])))
            path.append({"id": best,
                         "activation": round(activation[best], 4),
                         "via": {"src": current, "dst": best,
                                 "layer": meta["layer"],
                                 "relation": meta["relation"],
                                 "weight": meta["weight"]}})
            visited.add(best)
            current = best
        result["path"] = path
        result["branches"] = branches[:12]
        depth_of = {p["id"]: i for i, p in enumerate(path)}
        result["ranked"] = sorted(
            (_ranked_entry(nid, act, depth_of.get(nid, 0),
                           "path" if nid in depth_of else "seed", node_map)
             for nid, act in activation.items()),
            key=lambda r: (-r["fused"], r["id"]))[:limit]
    return result
