"""Cross-row invariants over materialized state (review §8.2/§9).

These are checks that need the WHOLE table family (endpoints exist,
DAG relations stay acyclic) — they run after every event of a batch has
been applied, on both the genesis and the incremental path.
"""
from __future__ import annotations

import sqlite3
from collections import defaultdict

from ..domain.events import DAG_RELATIONS


def validate_materialized_state(conn: sqlite3.Connection) -> None:
    """Validate cross-row invariants after every event has been applied."""
    missing = conn.execute(
        "SELECT e.src, e.dst, e.relation FROM memory_edges e"
        " LEFT JOIN memory_nodes s ON s.memory_id=e.src"
        " LEFT JOIN memory_nodes d ON d.memory_id=e.dst"
        " WHERE s.memory_id IS NULL OR d.memory_id IS NULL LIMIT 1"
    ).fetchone()
    if missing:
        raise ValueError(f"edge has unknown endpoint: {missing!r}")
    missing_link = conn.execute(
        "SELECT l.memory_id, l.digest FROM memory_asset_links l"
        " LEFT JOIN memory_nodes n ON n.memory_id = l.memory_id"
        " LEFT JOIN memory_assets a ON a.digest = l.digest"
        " WHERE n.memory_id IS NULL OR a.digest IS NULL LIMIT 1"
    ).fetchone()
    if missing_link:
        raise ValueError(
            f"asset link has unknown endpoint: {missing_link!r}")
    for relation in sorted(DAG_RELATIONS):
        if _has_cycle(conn, relation):
            raise ValueError(f"cycle detected in {relation!r} relation")


def _has_cycle(conn: sqlite3.Connection, relation: str) -> bool:
    """Acyclicity of one relation's edge set in O(V+E) — an iterative
    three-color DFS over the adjacency. The previous per-source
    recursive CTE walked reachability from EVERY edge source, which is
    O(V·E) on a long lineage chain (a 1100-deep supersedes chain
    measured 41s in materialize; this form is linear and <1s)."""
    adjacency: dict[str, list[str]] = defaultdict(list)
    for src, dst in conn.execute(
            "SELECT src, dst FROM memory_edges WHERE relation=?"
            " ORDER BY src, dst", (relation,)):
        adjacency[str(src)].append(str(dst))
    WHITE, GRAY, BLACK = 0, 1, 2
    color: dict[str, int] = defaultdict(int)     # absent == WHITE
    for start in sorted(adjacency):
        if color[start] != WHITE:
            continue
        # frame: [node, index into its adjacency]
        stack: list[list] = [[start, 0]]
        color[start] = GRAY
        while stack:
            frame = stack[-1]
            node, idx = frame
            children = adjacency.get(node, ())
            if idx < len(children):
                frame[1] += 1
                child = children[idx]
                if color[child] == GRAY:
                    return True                  # back-edge = cycle
                if color[child] == WHITE:
                    color[child] = GRAY
                    stack.append([child, 0])
            else:
                color[node] = BLACK
                stack.pop()
    return False
