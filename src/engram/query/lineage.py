"""Typed lineage queries over the memory semantic graph (review §10.3).

Three graphs must stay separate:

- Event DAG          — event parents; causal order and replay (replay.py)
- Memory graph       — memory_edges rows; ledger FACTS (this module)
- Derived similarity — trigram/vector views; rebuildable, never authoritative

This module owns the second one's lineage API. Lineage edges
(``supersedes`` / ``derived_from``) are stored src = NEWER, dst = OLDER
(the CLI update batch and snapshot's history layer both rely on this).

Branching is real: two concurrent updates of the same memory produce two
successor branches, and "who is the current version?" must return ALL
recallable leaves, never an arbitrary traversal-order pick (the old
``chain[dst] = src`` dict kept only whichever row came last).
"""
from __future__ import annotations

import heapq
import math
import sqlite3
from collections.abc import Iterator
from itertools import pairwise

from ..domain.times import parse_ts

LINEAGE_RELATIONS = ("supersedes", "derived_from")
RECALLABLE_STATUSES = ("active", "disputed")

# Outcomes of active_descendants (review §10.3):
#   converged — exactly one recallable leaf: lineage has a current version
#   conflict  — two or more recallable leaves: concurrent branches dispute
#   retired   — zero recallable leaves: every branch (or the root) retired
#   cycle     — successor walk revisited a node on the current path. The
#               per-relation DAG checks in replay.validate_materialized_state
#               do not cover the UNION of supersedes+derived_from, so a
#               cross-relation cycle is reported here instead of looping.
OUTCOME_CONVERGED = "converged"
OUTCOME_CONFLICT = "conflict"
OUTCOME_RETIRED = "retired"
OUTCOME_CYCLE = "cycle"

_MARKS = ",".join("?" for _ in LINEAGE_RELATIONS)


def _edges(conn: sqlite3.Connection, where: str, memory_id: str,
           order: str) -> list[dict]:
    rows = conn.execute(
        f"SELECT src, dst, relation, weight, confidence FROM memory_edges"
        f" WHERE relation IN ({_MARKS}) AND {where} ORDER BY {order}",
        (*LINEAGE_RELATIONS, memory_id)).fetchall()
    return [{"src": src, "dst": dst, "relation": rel,
             "weight": w if w is not None else None,
             "confidence": c}
            for src, dst, rel, w, c in rows]


def successors(conn: sqlite3.Connection, memory_id: str) -> list[dict]:
    """Newer versions of ``memory_id``: lineage edges pointing AT it.

    Edge direction is src=newer — a successor edge has dst = the old
    memory. Returns typed directed edges sorted by (relation, src).
    """
    return _edges(conn, "dst=?", memory_id, "relation, src")


def predecessors(conn: sqlite3.Connection, memory_id: str) -> list[dict]:
    """Older versions ``memory_id`` replaces or derives from: lineage
    edges pointing FROM it (src = this memory, dst = the older one)."""
    return _edges(conn, "src=?", memory_id, "relation, dst")


def _children(conn: sqlite3.Connection) -> dict[str, list[str]]:
    """src (newer) -> dst (older) reversed into old -> [newer...],
    deterministically ordered. Fetched once for the whole table: the
    lineage subgraph is tiny compared to the node set."""
    rows = conn.execute(
        f"SELECT src, dst FROM memory_edges WHERE relation IN"
        f" ({_MARKS}) ORDER BY relation, src", LINEAGE_RELATIONS)
    fwd: dict[str, list[str]] = {}
    for src, dst in rows:
        fwd.setdefault(str(dst), []).append(str(src))
    return fwd


def active_descendants(conn: sqlite3.Connection, memory_id: str) -> dict:
    """Resolve "who is the current version?" over lineage successors.

    Walks successor edges forward from ``memory_id`` collecting every
    reachable leaf (a node with no successors). Deterministic: children
    are visited in (relation, src) order and the first path to a node is
    kept, so repeated calls on the same projection return equal paths.
    The walk is iterative (explicit stack) — a >1000-hop lineage chain
    cannot hit the interpreter recursion limit (review info item).

    Returns ``{"root", "outcome", "leaves", "recallable"}`` where each
    leaf carries its status and the hop path from the root (excluding
    the root itself). ``recallable`` counts active/disputed leaves — the
    T9 guarantee is that ALL of them come back, never one arbitrary
    pick. A cycle anywhere on the walk yields outcome ``cycle`` with the
    offending path.
    """
    fwd = _children(conn)
    root = str(memory_id)
    # Statuses for every node the walk can touch: the root, every node
    # with successors (fwd keys) and every successor (fwd values — the
    # leaves live there). Endpoints exist per materialized invariant.
    involved = {root}
    involved.update(fwd)
    for news in fwd.values():
        involved.update(news)
    marks = ",".join("?" for _ in involved)
    statuses = {
        str(mid): str(st) for mid, st in conn.execute(
            f"SELECT memory_id, status FROM memory_nodes"
            f" WHERE memory_id IN ({marks})", tuple(sorted(involved)))
    }
    # Root may be a leaf itself only when nothing succeeds it.
    if root not in fwd:
        return _result(root, [(root, ())], statuses)

    leaves: list[tuple[str, tuple]] = []
    visited: set[str] = set()
    # iterative depth-first over frames (node, path, child iterator):
    # same order, first-path-wins, and cycle short-circuit as the
    # recursive original — without the recursion-depth ceiling
    stack: list[tuple[str, tuple, Iterator[str]]] = \
        [(root, (), iter(fwd[root]))]
    on_path: set[str] = {root}
    cycle_at: str | None = None
    while stack:
        node, path, children = stack[-1]
        advanced = False
        for child in children:
            if child in on_path:
                cycle_at = child          # back-edge: union cycle
                break
            if child in visited:
                continue                  # diamond, already recorded
            visited.add(child)
            hop = path + (child,)
            if child in fwd:
                on_path.add(child)
                stack.append((child, hop, iter(fwd[child])))
                advanced = True
                break
            leaves.append((child, hop))
        if cycle_at is not None:
            break
        if not advanced:
            stack.pop()
            on_path.discard(node)

    if cycle_at is not None:
        return {"root": root, "outcome": OUTCOME_CYCLE, "leaves": [],
                "recallable": 0, "cycle": cycle_at}
    return _result(root, leaves, statuses)


def _result(root: str, leaves: list[tuple[str, tuple]],
            statuses: dict[str, str]) -> dict:
    entries = [{"memory_id": mid, "status": statuses.get(mid, "unknown"),
                "path": [{"memory_id": hop} for hop in path]}
               for mid, path in sorted(leaves)]
    recallable = [e for e in entries
                  if e["status"] in RECALLABLE_STATUSES]
    if not recallable:
        outcome = OUTCOME_RETIRED
    elif len(recallable) == 1:
        outcome = OUTCOME_CONVERGED
    else:
        outcome = OUTCOME_CONFLICT
    return {"root": root, "outcome": outcome, "leaves": entries,
            "recallable": len(recallable)}


def lineage_ancestry(conn: sqlite3.Connection, memory_id: str,
                     limit: int = 8) -> list[dict]:
    """Walk predecessors (older versions) toward the lineage root.
    Branching backwards is possible too (a memory may derive from two
    older ones); breadth-first with a global ``limit`` cap keeps the
    drill payload bounded. Deterministic order (ts of the edge event is
    not in this table; (relation, dst) is)."""
    back: dict[str, list[str]] = {}
    fwd = _children(conn)
    for old, news in fwd.items():
        for new in news:
            back.setdefault(new, []).append(old)
    for node, elders in back.items():
        elders.sort()
    out: list[dict] = []
    seen = {str(memory_id)}
    frontier = [str(memory_id)]
    while frontier and len(out) < limit:
        node = frontier.pop(0)
        for older in back.get(node, ()):
            if older in seen or len(out) >= limit:
                continue
            seen.add(older)
            out.append({"memory_id": older, "relation": "predecessor"})
            frontier.append(older)
    return out


# ---- trusted-path explanation (review §10.5 / P2-2.3, T10) --------------------
#
# p(e) = clamp(relation_prior × weight × confidence × temporal_factor, ε, 1)
# cost(e) = -log(p(e)) + direction_penalty + type_penalty
#
# Costs are strictly non-negative, so Dijkstra is the reliable baseline
# ("how did X influence Y", "which commit/evidence backs this rule",
# "most-trusted path from the old version to the current one"). Open
# recall has no admissible heuristic and must NOT use this.
RELATION_PRIOR = {
    "supersedes": 0.9, "derived_from": 0.8, "supports": 0.7,
    "contradicts": 0.7, "caused_by": 0.6, "part_of": 0.6,
    "about": 0.5, "attached_to": 0.5, "related_to": 0.4,
    "before": 0.4, "after": 0.4, "evokes": 0.3,
}
DEFAULT_RELATION_PRIOR = 0.3
PROBABILITY_EPSILON = 1e-6
DEFAULT_WEIGHT = 0.5
DEFAULT_CONFIDENCE = 1.0
# Directed relations store src = NEWER (supersedes/derived_from). Walking
# them WITH the storage direction (dst -> src, i.e. old -> new) is free;
# walking against it pays: the reverse hop is an explanation convenience,
# not the relation's authored meaning.
BACKWARD_PENALTY = 0.2


def edge_probability(edge: dict, as_of=None) -> float | None:
    """Trust probability of one typed edge, or None when a temporal
    window excludes it entirely at ``as_of`` (an expired edge carries no
    cost — it is absent, not merely expensive)."""
    if as_of is not None:
        lo = parse_ts(edge.get("valid_from")) if edge.get("valid_from") \
            else None
        hi = parse_ts(edge.get("valid_until")) if edge.get("valid_until") \
            else None
        if lo is not None and as_of < lo:
            return None
        if hi is not None and as_of > hi:
            return None
    prior = RELATION_PRIOR.get(str(edge.get("relation")),
                               DEFAULT_RELATION_PRIOR)
    weight = edge.get("weight")
    weight = float(weight) if isinstance(weight, (int, float)) \
        else DEFAULT_WEIGHT
    confidence = edge.get("confidence")
    confidence = float(confidence) if isinstance(confidence, (int, float)) \
        else DEFAULT_CONFIDENCE
    return min(max(prior * weight * confidence, PROBABILITY_EPSILON), 1.0)


def edge_cost(edge: dict, from_node: str) -> float:
    """-log p + direction penalty. ``from_node`` decides direction: for
    supersedes/derived_from, hopping dst -> src (old -> new) follows the
    authored direction; src -> dst pays BACKWARD_PENALTY."""
    p = edge_probability(edge)
    if p is None:                       # temporal gate already applied
        return math.inf
    cost = -math.log(p)
    if (edge.get("relation") in LINEAGE_RELATIONS
            and str(from_node) == str(edge.get("src"))):
        cost += BACKWARD_PENALTY        # newer -> older: against direction
    return cost


def _edge_rows(conn: sqlite3.Connection) -> list[tuple]:
    return conn.execute(
        "SELECT src, dst, relation, weight, confidence, valid_from,"
        " valid_until FROM memory_edges"
        " ORDER BY relation, src, dst").fetchall()


def shortest_path(conn: sqlite3.Connection, source: str, target: str,
                  as_of=None, heuristic=None) -> dict | None:
    """Most-trusted path ``source -> target`` over typed edges
    (Dijkstra when ``heuristic`` is None — the A* h=0 equivalent).

    Returns {source, target, cost, nodes, edges, optimal} or None when
    unreachable. Deterministic: equal-cost ties resolve to the
    lexicographically smallest node sequence.

    ``heuristic``: optional callable(node) -> non-negative estimate. An
    embedding cosine-to-target is NOT a provable distance lower bound,
    so ANY supplied heuristic marks the result ``optimal=false`` —
    weighted-A*/best-first approximate, never "most-trusted shortest"
    (review §10.5)."""
    source, target = str(source), str(target)
    adj: dict[str, list[tuple[str, dict]]] = {}
    for src, dst, rel, w, c, vf, vu in _edge_rows(conn):
        edge = {"src": str(src), "dst": str(dst), "relation": rel,
                "weight": w, "confidence": c, "valid_from": vf,
                "valid_until": vu}
        if edge_probability(edge, as_of) is None:
            continue                    # temporally excluded: absent
        adj.setdefault(str(src), []).append((str(dst), edge))
        adj.setdefault(str(dst), []).append((str(src), edge))
    if source not in adj or target not in adj:
        return None

    def h_of(node: str) -> float:
        return max(0.0, float(heuristic(node))) \
            if heuristic is not None else 0.0

    # heap entries (f, path): g + h(node) for ordering, the path tuple
    # in the key makes equal-cost ties deterministic AND
    # lexicographically minimal. With heuristic=None (h=0) this IS
    # Dijkstra: first pop of a node settles it at its final cost.
    best_g: dict[str, float] = {source: 0.0}
    heap = [(h_of(source), (source,))]
    while heap:
        f, path = heapq.heappop(heap)
        node = path[-1]
        g = f - h_of(node)
        if g > best_g.get(node, math.inf) + 1e-12:
            continue                    # stale entry
        if node == target:
            edges = []
            for a, b in pairwise(path):
                hop = min((e for n, e in adj[a] if n == b),
                          key=lambda e: (edge_cost(e, a), e["relation"]))
                edges.append({"src": hop["src"], "dst": hop["dst"],
                              "relation": hop["relation"],
                              "cost": round(edge_cost(hop, a), 6)})
            return {"source": source, "target": target,
                    "cost": round(g, 6), "nodes": list(path),
                    "edges": edges, "optimal": heuristic is None}
        for nb, edge in adj[node]:
            step = edge_cost(edge, node)
            if step == math.inf:
                continue
            ng = g + step
            if ng < best_g.get(nb, math.inf) - 1e-12:
                best_g[nb] = ng
                heapq.heappush(heap, (ng + h_of(nb), path + (nb,)))
    return None
