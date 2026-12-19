"""JSONL-layer raw search — the audit-floor counterpart of the memory
and sqlite search surfaces.

Enumerates COMMITTED events only, via the schema-v2 ``ledger_locations``
point-read index (review §13.3): every (chunk, line, byte_offset) is a
seek+readline, never a full-file scan, and torn crash fragments that
carry no location row are invisible by construction. Substring match is
case-insensitive over the decoded raw line; hits are newest-first
(chunk DESC, line DESC) and hard-capped.
"""
from __future__ import annotations

import json
from pathlib import Path

_MAX_LIMIT = 50
# The audit floor ships the WHOLE committed line: the card's horizontal
# scroll is the reading affordance, so any server-side snippet window
# permanently hides everything past the cut (observed live: every hub
# line exceeds 240 chars, so the tail view ended each card with "…").
# _RAW_MAX is only a defensive ceiling against a pathological
# multi-megabyte event bloating a 50-card page — explicit ellipsis plus
# a raw_truncated flag, never a silent window.
_RAW_MAX = 100_000


def _full_line(raw: str) -> tuple[str, bool]:
    """The complete line, or the defensively capped head with a flag."""
    if len(raw) <= _RAW_MAX:
        return raw, False
    return raw[:_RAW_MAX] + "…", True


def ledger_search(snap, ledger_dir: Path, q: str, limit: int = 20,
                  cursor: tuple[str, int] | None = None) -> dict:
    """Substring search over committed lines; an EMPTY query is BROWSE
    mode — the newest committed lines, same shape, no filter. The jsonl
    tab's default face is the ledger tail as one card per line, each
    card carrying the line in FULL (the <pre> scrolls horizontally —
    a snippet here would hide the cut-off part forever); a query only
    narrows which lines appear."""
    q = (q or "").strip().lower()
    limit = max(1, min(int(limit), _MAX_LIMIT))
    # CONCURRENCY: the snapshot connection is shared across threadpool
    # workers with NO serialization (snapshot.py's check_same_thread=
    # False only disables the affinity check). Every DB touch here is a
    # short single statement fully materialized BEFORE any file IO —
    # holding an open cursor across the seek/readline loop below let a
    # concurrent endpoint corrupt the cursor state (observed live:
    # fetchone() -> None, 0-length rows, count -> None).
    total = (snap.conn.execute(
        "SELECT count(*) FROM ledger_locations").fetchone() or (0,))[0]
    where = ""
    params: tuple = ()
    if cursor is not None:
        where = " WHERE chunk < ? OR (chunk = ? AND line < ?)"
        params = (cursor[0], cursor[0], cursor[1])
    eligible = (snap.conn.execute(
        f"SELECT count(*) FROM ledger_locations{where}", params
    ).fetchone() or (0,))[0]
    locations = snap.conn.execute(
        f"SELECT chunk, line, byte_offset, event_id"
        f" FROM ledger_locations{where}"
        " ORDER BY chunk DESC, line DESC", params).fetchall()
    matches: list[dict] = []
    scanned = 0
    last_seen: tuple[str, int] | None = None
    handle = None
    current_chunk = None
    try:
        for chunk, line, offset, ev_id in locations:
            scanned += 1
            last_seen = (str(chunk), int(line))
            if chunk != current_chunk:
                if handle is not None:
                    handle.close()
                current_chunk = chunk
                try:
                    handle = (Path(ledger_dir) / chunk).open("rb")
                except OSError:
                    handle = None
                    continue
            if handle is None:
                continue
            handle.seek(offset)
            raw = handle.readline().decode("utf-8", errors="replace").strip()
            if not q or q in raw.lower():
                try:
                    event = json.loads(raw) or {}
                except ValueError:
                    event = {}
                provenance = event.get("provenance")
                if not isinstance(provenance, dict):
                    provenance = {}
                parents = event.get("parents")
                raw_out, raw_capped = _full_line(raw)
                matches.append({
                    "chunk": chunk, "line": line, "event_id": ev_id,
                    "kind": (event.get("kind")
                             if isinstance(event.get("kind"), str) else None),
                    "ts": (event.get("ts")
                           if isinstance(event.get("ts"), str) else None),
                    "actor": (event.get("actor")
                              if isinstance(event.get("actor"), str) else None),
                    "agent": (provenance.get("agent")
                              if isinstance(provenance.get("agent"), str)
                              else None),
                    "model": (provenance.get("model")
                              if isinstance(provenance.get("model"), str)
                              else None),
                    "parent_count": len(parents) if isinstance(parents, list)
                    else 0,
                    "raw": raw_out,
                    "raw_truncated": raw_capped,
                })
                if len(matches) >= limit:
                    break
    finally:
        if handle is not None:
            handle.close()
    _attach_subjects(snap, matches)
    truncated = scanned < eligible
    return {
        "query": q,
        "matches": matches,
        "hits": len(matches),
        "scanned": scanned,
        "total_events": total,
        "truncated": truncated,
        "next_cursor": (f"{last_seen[0]}:{last_seen[1]}"
                        if truncated and last_seen else None),
    }


def _attach_subjects(snap, matches: list[dict], cap: int = 6) -> None:
    """Which memory nodes each hit event touches (schema-v2 subjects
    index, one bounded IN batch) — the bridge the graph animation and
    the card chips use to light the projection layer from a raw hit."""
    ev_ids = [m["event_id"] for m in matches if m["event_id"]]
    if not ev_ids:
        return
    by_event: dict[str, set[str]] = {}
    for start in range(0, len(ev_ids), 500):
        batch = ev_ids[start:start + 500]
        marks = ",".join("?" for _ in batch)
        for ev, mid in snap.conn.execute(
                f"SELECT event_id, memory_id FROM memory_event_subjects"
                f" WHERE event_id IN ({marks})", tuple(batch)).fetchall():
            by_event.setdefault(str(ev), set()).add(str(mid))
    for m in matches:
        subs = sorted(by_event.get(str(m["event_id"]), ()))
        m["subjects"] = subs[:cap]
        m["subjects_total"] = len(subs)
