"""Semantic input identity for Dream package freshness and reuse.

This module intentionally has no dependency on the Dream publisher.  It
reads a replayed SQLite connection and returns deterministic, content-only
bindings for the data a candidate can depend on: recallable memories,
evidence closure, relationships, status, and validity.  Ledger operation
timestamps, event ids/parents, sequence numbers, receipt counters, and run
records are excluded.  Publishers can keep those values in provenance while
using :func:`semantic_input_digest` for package identity.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from .domain.codec import canonical_json, content_sha256

SEMANTIC_INPUT_SCHEMA = "semantic-input/1"
RECALLABLE_STATUSES = ("active", "disputed")
_OPERATIONAL_ALGORITHM_KEYS = frozenset({
    "run_id", "started_at", "ended_at", "created_at", "recorded_at",
    "timestamp", "event_count", "ledger_lines", "ledger_fingerprint",
    "projection_state_hash", "state_hash", "input_digest", "provenance",
})


def _canonical(value: Any) -> str:
    return canonical_json(value)


def digest(value: Any) -> str:
    """Return a stable ``sha256:`` digest for a JSON-compatible value."""
    return content_sha256(value)


def _rows(conn, sql: str, params: Iterable[Any] = ()) -> list[dict]:
    cursor = conn.execute(sql, tuple(params))
    names = [column[0] for column in cursor.description or ()]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _node(row: Mapping[str, Any]) -> dict:
    """Select meaning-bearing node fields and deliberately omit timestamps.

    ``recorded_at`` and ``sequence`` describe when/how a fact entered the
    ledger; neither changes its candidate meaning.  Receipt counters and
    ``last_recalled_at`` are observations and are omitted for the same
    reason.  The promoted columns are used instead of raw payload JSON so a
    free-form operational field cannot accidentally alter semantic identity.
    """
    return {
        "memory_id": row.get("memory_id"),
        "type": row.get("type"),
        "text": row.get("text"),
        "level": row.get("level"),
        "status": row.get("status"),
        "scope": row.get("scope") or "general",
        "source": row.get("source"),
        "confidence": row.get("confidence"),
        "importance": row.get("importance"),
        "affect": row.get("affect"),
        "semantic_key": row.get("semantic_key"),
        "valid_from": row.get("valid_from"),
        "valid_until": row.get("valid_until"),
    }


def _edge(row: Mapping[str, Any]) -> dict:
    # ``payload_json`` may contain notes or operation timestamps.  The
    # promoted relationship fields are the candidate-relevant contract.
    return {
        "src": row.get("src"),
        "dst": row.get("dst"),
        "relation": row.get("relation"),
        "weight": row.get("weight"),
        "confidence": row.get("confidence"),
        "valid_from": row.get("valid_from"),
        "valid_until": row.get("valid_until"),
    }


def _evidence(row: Mapping[str, Any]) -> dict:
    # ``created_at`` is an operation timestamp.  A digest/locator/note change
    # is content-bearing and therefore remains part of the binding.
    return {
        "evidence_id": row.get("evidence_id"),
        "kind": row.get("kind"),
        "locator": row.get("locator"),
        "note": row.get("note"),
        "digest": row.get("digest"),
    }


def _stable_algorithm(algorithm: Mapping[str, Any] | None) -> dict:
    """Drop operational provenance if a caller passes a broad config map."""
    if not isinstance(algorithm, Mapping):
        return {}
    return {str(key): value for key, value in algorithm.items()
            if str(key) not in _OPERATIONAL_ALGORITHM_KEYS}


def recallable_nodes(conn) -> list[dict]:
    """The engine's recallable-node view (active/disputed, id-ordered) — one
    loader shared by Dream's candidate builder and DeepDream's audit."""
    return [{"id": r[0], "text": r[1], "level": r[2], "status": r[3],
             "source": r[4], "conf": r[5], "scope": r[6], "type": r[7],
             "semantic_key": r[8]}
            for r in conn.execute(
        "SELECT memory_id, text, level, status, source, confidence,"
        " scope, type, semantic_key FROM memory_nodes"
        " WHERE status IN ('active','disputed')"
        " ORDER BY memory_id").fetchall()]


def _live_nodes(conn) -> list[dict]:
    rows = _rows(
        conn,
        "SELECT memory_id, type, scope, source, text, level, status,"
        " confidence, importance, affect, valid_from, valid_until,"
        " semantic_key FROM memory_nodes"
        " WHERE status IN (?, ?) ORDER BY memory_id",
        RECALLABLE_STATUSES,
    )
    return [_node(row) for row in rows]


def _all_edges(conn) -> list[dict]:
    rows = _rows(
        conn,
        "SELECT src, dst, relation, weight, confidence, valid_from,"
        " valid_until FROM memory_edges ORDER BY src, dst, relation",
    )
    return [_edge(row) for row in rows]


def _evidence_closure(conn, live_ids: set[str]) -> tuple[list[dict], list[dict]]:
    links = _rows(
        conn,
        "SELECT memory_id, evidence_id, ordinal FROM memory_evidence_links"
        " WHERE memory_id IN (SELECT memory_id FROM memory_nodes"
        " WHERE status IN (?, ?)) ORDER BY memory_id, ordinal, evidence_id",
        RECALLABLE_STATUSES,
    )
    evidence_ids = {row["evidence_id"] for row in links}
    if not evidence_ids:
        return [], links
    marks = ",".join("?" for _ in evidence_ids)
    evidence = _rows(
        conn,
        "SELECT evidence_id, kind, locator, note, digest FROM memory_evidence"
        f" WHERE evidence_id IN ({marks}) ORDER BY evidence_id",
        sorted(evidence_ids),
    )
    return [_evidence(row) for row in evidence], links


def semantic_snapshot(conn, algorithm: Mapping[str, Any] | None = None) -> dict:
    """Build the canonical semantic dependency snapshot for ``conn``.

    Relationships touching a recallable node are retained, including an
    endpoint that is retired, because that relationship can affect audit or
    a structural candidate gate.  Unlinked evidence and retired-only graph
    state are outside the candidate input and do not perturb the digest.
    """
    nodes = _live_nodes(conn)
    live_ids = {row["memory_id"] for row in nodes}
    edges = [row for row in _all_edges(conn)
             if row["src"] in live_ids or row["dst"] in live_ids]
    evidence, links = _evidence_closure(conn, live_ids)
    return {
        "schema_version": SEMANTIC_INPUT_SCHEMA,
        "algorithm": _stable_algorithm(algorithm),
        "nodes": nodes,
        "edges": edges,
        "evidence": evidence,
        "evidence_links": links,
    }


def semantic_input_digest(conn, algorithm: Mapping[str, Any] | None = None) -> str:
    """Digest the semantic snapshot; operation metadata is excluded."""
    return digest(semantic_snapshot(conn, algorithm))


def _context_maps(conn) -> tuple[dict[str, dict], dict[str, list[dict]],
                      dict[str, list[dict]], dict[str, list[dict]]]:
    nodes = {row["memory_id"]: row for row in _live_nodes(conn)}
    edges = _all_edges(conn)
    edges_by_member: dict[str, list[dict]] = {mid: [] for mid in nodes}
    for row in edges:
        for mid in (row["src"], row["dst"]):
            if mid in nodes:
                edges_by_member[mid].append(row)

    evidence, links = _evidence_closure(conn, set(nodes))
    evidence_by_id = {row["evidence_id"]: row for row in evidence}
    links_by_member: dict[str, list[dict]] = {mid: [] for mid in nodes}
    evidence_by_member: dict[str, list[dict]] = {mid: [] for mid in nodes}
    for link in links:
        mid = link["memory_id"]
        if mid not in nodes:
            continue
        clean_link = {"memory_id": mid, "evidence_id": link["evidence_id"],
                      "ordinal": link["ordinal"]}
        links_by_member[mid].append(clean_link)
        evidence_row = evidence_by_id.get(link["evidence_id"])
        if evidence_row is not None:
            evidence_by_member[mid].append(evidence_row)
    return nodes, edges_by_member, links_by_member, evidence_by_member


def member_binding(conn, memory_id: str) -> dict:
    """Return one member's semantic context, including evidence and edges."""
    return member_contexts(conn).get(memory_id, {
        "schema_version": SEMANTIC_INPUT_SCHEMA,
        "memory_id": memory_id,
        "node": None,
        "evidence_links": [],
        "evidence": [],
        "edges": [],
    })


def member_digest(conn, memory_id: str) -> str:
    return digest(member_binding(conn, memory_id))


def member_bindings(conn, *, statuses: Iterable[str] = RECALLABLE_STATUSES) -> dict[str, str]:
    """Return per-member semantic hashes for freshness/hot-view checks."""
    allowed = set(statuses)
    contexts = member_contexts(conn, statuses=allowed)
    out: dict[str, str] = {}
    for memory_id in sorted(contexts):
        out[memory_id] = digest(contexts[memory_id])
    return out


def member_contexts(conn, *, statuses: Iterable[str] = RECALLABLE_STATUSES) \
        -> dict[str, dict]:
    """Build every member context with one projection scan.

    Candidate construction often needs context for several watchlist members;
    callers should use this batch form rather than invoking
    :func:`member_binding` repeatedly.
    """
    allowed = set(statuses)
    nodes, edges, links, evidence = _context_maps(conn)
    return {
        memory_id: {
            "schema_version": SEMANTIC_INPUT_SCHEMA,
            "memory_id": memory_id,
            "node": nodes[memory_id],
            "evidence_links": links.get(memory_id, []),
            "evidence": evidence.get(memory_id, []),
            "edges": edges.get(memory_id, []),
        }
        for memory_id in sorted(nodes)
        if nodes[memory_id].get("status") in allowed
    }


def _recorded_bindings(recorded: Mapping[str, Any] | Iterable[Mapping[str, Any]]) \
        -> dict[str, str]:
    """Normalize a package's row/hash shape without inventing bindings."""
    if isinstance(recorded, Mapping):
        if isinstance(recorded.get("rows"), list):
            recorded = recorded["rows"]
        else:
            return {str(k): str(v) for k, v in recorded.items()
                    if isinstance(k, str) and isinstance(v, str) and v}
    out: dict[str, str] = {}
    for row in recorded:
        if not isinstance(row, Mapping):
            continue
        members = row.get("membership") or []
        hashes = row.get("membership_semantic_hashes")
        if not isinstance(hashes, Mapping):
            # A legacy content/state hash is not a semantic binding.  Skip
            # it so callers cannot accidentally bless an old package as v3.
            continue
        for memory_id in members:
            value = hashes.get(memory_id)
            if isinstance(memory_id, str) and isinstance(value, str) and value:
                out[memory_id] = value
    return out


def hot_view(conn, recorded: Mapping[str, Any] | Iterable[Mapping[str, Any]]) -> list[dict]:
    """Return new or semantically changed recallable members.

    ``recorded`` may be a direct ``{memory_id: digest}`` map or package rows
    carrying ``membership_semantic_hashes``.  Missing hashes are ignored;
    this is deliberately fail-closed for legacy packages.
    """
    previous = _recorded_bindings(recorded)
    current = member_bindings(conn)
    nodes = {row["memory_id"]: row for row in _live_nodes(conn)}
    out: list[dict] = []
    for memory_id in sorted(current):
        row = nodes[memory_id]
        if memory_id not in previous:
            out.append({"id": memory_id, "text": row["text"],
                        "status": row["status"], "scope": row["scope"],
                        "type": row["type"]})
        elif previous[memory_id] != current[memory_id]:
            out.append({"id": memory_id, "text": row["text"],
                        "status": row["status"], "scope": row["scope"],
                        "type": row["type"], "changed": True})
    return out


# Naming aliases make the boundary easy to discover for package/recovery
# callers while keeping the short forms convenient in the implementation.
semantic_member_binding = member_binding
semantic_member_hash = member_digest
semantic_member_bindings = member_bindings


__all__ = [
    "RECALLABLE_STATUSES",
    "SEMANTIC_INPUT_SCHEMA",
    "digest",
    "hot_view",
    "member_binding",
    "member_bindings",
    "member_contexts",
    "member_digest",
    "semantic_input_digest",
    "semantic_member_binding",
    "semantic_member_bindings",
    "semantic_member_hash",
    "semantic_snapshot",
]
