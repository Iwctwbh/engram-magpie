"""Memory-first consumer surface for agents and CLI sessions."""
from __future__ import annotations

from pathlib import Path

from .package import hot_view, package_state, snapshot_from_meta
from .read_snapshot import read_snapshot
from .render import render_memory

# Compact watchlist rendering: example pairs shown per reason category.
# The consumer surface only needs to know review debt exists and its shape;
# full detail stays below this consumer surface and is reached only through a
# dedicated review workflow, never by asking an ordinary agent to open package
# files directly.
DEFAULT_WATCHLIST_SAMPLES = 2
DEFAULT_MEMORY_TOKENS = 1600


def memory_context(ledger_dir: str | Path,
                   derived_root: str | Path | None = None, *,
                   budget_tokens: int = DEFAULT_MEMORY_TOKENS,
                   scopes=None, scope_prefixes=None, validity: str = "all", as_of=None,
                   detail: str = "compact") -> dict:
    """Read-only, whole-response budget for the agent memory overview.

    Cards name actual source memories, never synthetic package-row IDs.
    A mixed-scope baseline is expanded BEFORE filtering; no aggregated text
    can carry an excluded member back into the response. Existing full
    baseline rendering remains available through ``render_consumer``.
    """
    from .query.analysis import RetrievalConfig
    from .query.context import ContextPackager
    from .query.request import QueryContext
    from .query.retrieval import RetrievalService

    request = QueryContext.from_inputs(scopes=scopes, scope_prefixes=scope_prefixes,
                                      validity=validity, as_of=as_of)
    conn, meta = read_snapshot(Path(ledger_dir), derived_root=derived_root)
    try:
        snap = snapshot_from_meta(conn, meta)
        pkg, status, _reason = package_state(ledger_dir, derived_root, snap)
        service = RetrievalService(conn, as_of=request.as_of,
                                   config=RetrievalConfig(validity_mode=request.validity))
        allowed = service.allowed_ids(scopes=request.scopes, scope_prefixes=request.scope_prefixes)
        rows = {r[0]: {"memory_id": r[0], "type": r[1], "text": r[2],
                       "status": r[3], "level": r[4], "scope": r[5],
                       "source": r[6]}
                for r in conn.execute(
                    "SELECT memory_id,type,text,status,level,scope,source"
                    " FROM memory_nodes ORDER BY memory_id") if r[0] in allowed}
        baseline_ids: list[str] = []
        hot_ids: set[str] = set()
        watchlist_count = 0
        if pkg is not None and status == "fresh":
            baseline_ids = list(dict.fromkeys(
                mid for row in pkg.get("rows", [])
                for mid in row.get("membership", []) if mid in allowed))
            hot_ids = {r["id"] for r in hot_view(pkg, snap)} & allowed
            watchlist_count = sum(
                bool(w.get("members")) and set(w["members"]) <= allowed
                for w in pkg.get("watchlist", []))
        position = {mid: i for i, mid in enumerate(baseline_ids)}
        level_order = {"locked": 0, "core": 1, "normal": 2}
        ordered = sorted(rows, key=lambda mid: (
            level_order.get(rows[mid]["level"], 9),
            0 if mid in hot_ids else 1,
            position.get(mid, len(position)), mid))
        items = []
        for mid in ordered:
            origin = ("hot" if mid in hot_ids else "baseline" if mid in position
                      else "current")
            items.append({**rows[mid], "why": [origin]})
        preamble = (
            f"> package {status}; {len(baseline_ids)} baseline sources;"
            f" {len(hot_ids)} hot sources; {len(rows)} visible memories.\n"
            f"> Watchlist: {watchlist_count} in-scope pairs (advisory);"
            " use the explicit review workflow for details.")
        if status != "fresh":
            preamble += "\n> deterministic internal fallback; current source memories."
        packed = ContextPackager(conn, as_of=request.as_of).package(
            items, query="", title="Memory", detail=detail,
            budget_tokens=budget_tokens, max_results=None,
            mandatory_ids=[mid for mid, row in rows.items()
                           if row["source"] == "user_explicit"],
            allowed_ids=allowed, preamble=preamble)
        if packed["envelope"].get("error"):
            raise ValueError(
                f"memory token budget {budget_tokens} is below the minimum response"
                f" envelope {packed['envelope']['envelope_reserve']}; increase --budget-tokens")
        packed["envelope"]["budget_basis"] = "markdown"
        packed["context"] = {**request.metadata(), "package_status": status,
                             "baseline_sources": len(baseline_ids),
                             "hot_sources": len(hot_ids),
                             "watchlist_pairs": watchlist_count}
        return packed
    finally:
        conn.close()


def _line(row: dict) -> str:
    flag = " ⚠disputed" if row.get("disputed") else ""
    scope = row.get("scope") or "general"
    mtype = row.get("type") or "memory"
    level = row.get("level") or "normal"
    return f"- {mtype}/{level}{flag} [{scope}] — {row.get('text', '')}"


def _budget_rows(rows: list[dict], budget: int | None) \
        -> tuple[list[dict], int]:
    if budget is None:
        return rows, 0
    kept: list[dict] = []
    used = 0
    for row in rows:
        line = _line(row)
        if row.get("level") not in ("locked", "core") and \
                used + len(line) + 1 > budget:
            continue
        kept.append(row)
        used += len(line) + 1
    return kept, len(rows) - len(kept)


def _watchlist_lines(watchlist: list[dict],
                     samples: int | None = DEFAULT_WATCHLIST_SAMPLES) \
        -> tuple[list[str], int]:
    """Render the advisory watchlist compactly.

    Returns the lines plus the number of omitted pairs. ``samples=None``
    (or negative at the CLI layer) restores the historical full listing;
    ``samples=0`` shows reason counts only. Full detail always remains in
    the internal package — the consumer surface is a summary, not the record
    for review work. Ordinary agent output must not advertise that storage
    detail as a drill-down route."""
    if samples is None:
        return [f"- {' + '.join(item.get('members') or [])}"
                f" · {item.get('reason', 'review required')}"
                for item in watchlist], 0
    groups: list[list] = []  # [reason, pairs]
    for item in watchlist:
        reason = item.get("reason", "review required")
        pair = " + ".join(item.get("members") or [])
        for group in groups:
            if group[0] == reason:
                group[1].append(pair)
                break
        else:
            groups.append([reason, [pair]])
    lines: list[str] = []
    omitted = 0
    for reason, pairs in groups:
        shown = pairs[:max(samples, 0)]
        omitted += len(pairs) - len(shown)
        line = f"- {reason} ×{len(pairs)}"
        if shown:
            line += " — e.g. " + "; ".join(shown)
        if len(pairs) > len(shown):
            line += f" (+{len(pairs) - len(shown)} more)"
        lines.append(line)
    return lines, omitted


def render_consumer(ledger_dir: str | Path,
                    derived_root: str | Path | None = None,
                    budget: int | None = None,
                    watchlist_samples: int | None = DEFAULT_WATCHLIST_SAMPLES
                    ) -> str:
    """Render the routine agent view, falling back safely when needed."""
    ledger_dir = Path(ledger_dir)
    conn, meta = read_snapshot(ledger_dir, derived_root=derived_root)
    snap = snapshot_from_meta(conn, meta)
    try:
        pkg, status, reason = package_state(ledger_dir, derived_root, snap)
        if status != "fresh" or pkg is None:
            fallback = render_memory(conn, budget)
            return (f"> package {status}: {reason or 'unavailable'};"
                    " deterministic internal fallback\n\n" + fallback)

        all_rows = [row for row in pkg.get("rows", [])
                    if isinstance(row, dict)]
        rows, omitted = _budget_rows(all_rows, budget)
        hot = hot_view(pkg, snap)
        baseline_identity = pkg.get("semantic_input_digest")
        if baseline_identity:
            provenance_note = (
                f"semantic input {baseline_identity[7:19]} ·"
                f" current ledger {snap.event_count} events")
        else:
            provenance_note = (
                f"baseline {pkg.get('event_count')}/{snap.event_count} events")
        out = [
            "# Memory",
            "",
            (f"> package {pkg['id']} · {provenance_note} ·"
             f" {reason or 'semantic input unchanged'}"),
            "",
            "## Baseline",
        ]
        out.extend(_line(row) for row in rows)
        if not rows:
            out.append("- (empty)")
        if omitted:
            drill_note = (f"*(omitted {omitted} baseline rows — use focused"
                          " search, then recall --id for selected memories)*")
            out += ["", drill_note]
        out += ["", "## Hot view"]
        out.extend(f"- [`{item['id']}`] [{item.get('scope') or 'general'}]"
                   f" — {item['text']}" for item in hot)
        if not hot:
            out.append("- (empty)")
        watchlist = pkg.get("watchlist") or []
        if watchlist:
            out += ["", "## ⚠ Watchlist (advisory)"]
            wl_lines, wl_omitted = _watchlist_lines(watchlist,
                                                    watchlist_samples)
            out.extend(wl_lines)
            if wl_omitted:
                out.append(f"*(omitted {wl_omitted} of {len(watchlist)}"
                           " watchlist pairs from the routine consumer view;"
                           " use the explicit review workflow for full detail)*")
        return "\n".join(out) + "\n"
    finally:
        conn.close()
