"""Memory projection: render Memory.md from the materialized SQLite state.

Chain link 3 (ledger -> SQLite -> Memory). Deterministic by construction:
no clocks, sorted rows, membership fixed before rendering (ADR 0005).
Level priority locked > core > normal; budget truncates normal first and
always reports what was omitted (decision 8). Scope-partitioned sections
(ADR 0008).
"""
from __future__ import annotations

import json
import sqlite3

LEVEL_ORDER = {"locked": 0, "core": 1, "normal": 2}
RECALLABLE = ("active", "disputed")


def _gist(text: str, payload_json: str) -> str:
    """Prefer an explicit one-line `abstract` from the event payload.

    Gists are data carried by the memory (written once, at append time or by a
    later Dream event) — never generated at render time, so rendering stays
    deterministic (ADR 0005).
    """
    try:
        abstract = (json.loads(payload_json) or {}).get("abstract")
    except (ValueError, TypeError):
        abstract = None
    if isinstance(abstract, str) and abstract.strip():
        return abstract.strip()
    return text


def _fmt(mid: str, mtype: str, level: str, status: str, text: str) -> str:
    flag = " ⚠disputed" if status == "disputed" else ""
    return f"- [`{mid}`] {mtype}/{level}{flag} — {text}"


def render_memory(conn: sqlite3.Connection, budget: int | None = None) -> str:
    """Render the deterministic Memory.md view from a replayed database."""
    meta = dict(conn.execute("SELECT key, value FROM replay_meta").fetchall())
    rows = conn.execute(
        "SELECT memory_id, type, scope, level, status, text, payload_json"
        " FROM memory_nodes WHERE status IN (?, ?)", RECALLABLE).fetchall()
    rows.sort(key=lambda r: (LEVEL_ORDER.get(r[3], 9), r[2] or "~", r[0]))

    core: list[str] = []
    by_scope: dict[str, list[str]] = {}
    for mid, mtype, scope, level, status, text, payload_json in rows:
        line = _fmt(mid, mtype, level, status, _gist(text, payload_json))
        if level in ("locked", "core"):
            core.append(line)
        else:
            by_scope.setdefault(scope or "general", []).append(line)

    normal_total = sum(len(v) for v in by_scope.values())
    omitted = 0
    if budget is not None:
        used = sum(len(line) + 1 for line in core)
        kept: dict[str, list[str]] = {}
        for scope in sorted(by_scope):
            lines = []
            for line in by_scope[scope]:
                if used + len(line) + 1 > budget:
                    break
                lines.append(line)
                used += len(line) + 1
            if lines:
                kept[scope] = lines
        omitted = normal_total - sum(len(v) for v in kept.values())
        by_scope = kept

    out = ["# Memory", ""]
    state = meta.get("state_hash", "")
    out.append(f"> rendered from memory.db · state `{state[:23]}` · {meta.get('event_count', '?')} events")
    out.append("")
    out.append("## Core")
    out.extend(core if core else ["- (empty)"])
    for scope in sorted(by_scope):
        out.extend(["", f"## {scope}"])
        out.extend(by_scope[scope])
    if omitted:
        drill_note = (f"*(omitted {omitted} normal memories — use focused"
                      " search, then recall --id for selected memories)*")
        out.extend(["", drill_note])
    return "\n".join(out) + "\n"
