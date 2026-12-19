"""ContextPackager — the ONE budget/representation engine for agent-facing
search output (docs/plans/PLAN-search-context-efficiency.md, P1).

Takes already-ranked retrieval items (a RetrievalTrace's ``fused`` rows or
gated bundle items — retrieval membership and order are FINAL here) and emits
a budgeted representation: full/summary/reference cards inside a token
budget, envelope reservation, progressive allocation with a mandatory floor,
and honest mandatory overflow. ``BundleBuilder._budget`` delegates to the
same allocation core so ``bundle()`` output and CLI search output can never
drift apart.

Read-only: the connection is only queried (conflict-group closure, node
facts for conflict members outside the result set); nothing is written.

Counter contract (plan Invariant 8): every count comes from one declared
counter. The default is the deterministic heuristic
``heuristic-cjk1-ascii4+8/v1`` — no new dependency, CJK-aware. An injected
counter hook with declared identity overrides it; a failing hook falls back
to the heuristic and the envelope records the downgrade.
"""
from __future__ import annotations

import re

COUNTER_IDENTITY = "heuristic-cjk1-ascii4+8/v1"

# Reference cards carry id/type/scope/why only; floor cost kept identical to
# the historical bundle reference tier so delegated behavior stays comparable.
REFERENCE_COST_FLOOR = 8

# Deterministic extract cap (tokens) for the summary representation
# (plan §2: summary intended cost 60-120 tokens; the extract is the lower
# bound of that band until P3 adds cached semantic summaries).
SUMMARY_CAP = 60
_PROTECTED_TYPES = frozenset({"rule", "preference", "procedure"})

# Safety margin (tokens) reserved for Markdown/tokenizer variance on top of
# the worst-case envelope lines (plan §3).
SAFETY_MARGIN = 16

# Sentence boundaries: CJK terminators split with or without following
# whitespace (Chinese prose has none); ASCII . / ; split only when
# followed by whitespace or end so decimals and versions stay intact.
_SENTENCE_SPLIT = re.compile(r"(?<=[。！？!?;；])\s*|(?<=[.;])(?:\s+|$)")

# Fidelity markers (plan P3): sentences carrying negation, quantities,
# dates, or conditions are preferentially kept inside the extract budget
# — a summary that silently drops "never deploy on Friday" is worse than
# a slightly less leading one.
_MARKER = re.compile(
    r"(?i)\b(?:never|not|no|cannot|don'?t|doesn'?t|except|unless|without)"
    r"|不|没|无|禁止|不能|不可|无法|除外|除了|\d")


def count_tokens(text: str) -> int:
    """The default deterministic counter: CJK characters 1:1, every other
    character len/4, +8 block overhead. Identical to the estimator the
    bundle budget historically used, so delegation changes policy, not the
    measuring stick."""
    text = str(text)
    cjk = sum(1 for ch in text if "\u3040" <= ch <= "\u9fff")
    return cjk + max(0, (len(text) - cjk) // 4) + 8


def summarize(text: str, cap_tokens: int = SUMMARY_CAP,
              counter=count_tokens) -> str:
    """Deterministic bounded extract (plan §2 fallback): whitespace-flattened
    sentences chosen greedily — marker sentences (negation/quantity/date/
    condition, see ``_MARKER``) first in document order, then leading
    fillers — while the joined body fits the token cap. Never truncate a
    sentence by characters: if no complete sentence fits, return "" so the
    consumer can retain a reference instead of an incomplete claim."""
    flat = " ".join(str(text or "").split())
    if not flat:
        return ""
    if counter(flat) <= cap_tokens:
        return flat
    parts = [p for p in _SENTENCE_SPLIT.split(flat) if p] or [flat]
    markers = [i for i, seg in enumerate(parts) if _MARKER.search(seg)]
    fillers = [i for i in range(len(parts)) if i not in set(markers)]
    chosen: list[int] = []
    for i in markers:              # fidelity pass: keep marker sentences
        if _fits(parts, chosen, i, counter, cap_tokens):
            chosen.append(i)
    for i in fillers:              # leading pass: contiguous, stop on miss
        if _fits(parts, chosen, i, counter, cap_tokens):
            chosen.append(i)
        else:
            break
    if not chosen:
        return ""
    return " ".join(parts[j] for j in sorted(chosen))


def _fits(parts: list[str], chosen: list[int], i: int, counter,
          cap_tokens: int) -> bool:
    return counter(" ".join(parts[j] for j in sorted([*chosen, i]))) \
        <= cap_tokens


def sanitize_body(text: str) -> str:
    """One line, single spaces — embedded newlines/tabs can never multiply
    Markdown structure (plan P2 acceptance)."""
    return " ".join(str(text or "").split())


def _is_exact(why) -> bool:
    return any(str(w) == "exact" or str(w).startswith("exact#")
               for w in (why or []))


def _requires_complete_text(item: dict, *, mandatory: bool = False) -> bool:
    return (mandatory or item.get("level") == "locked"
            or item.get("type") in _PROTECTED_TYPES
            or item.get("status") == "disputed"
            or item.get("source") == "user_explicit"
            or _is_exact(item.get("why")))


def _flags(item: dict) -> str:
    out = ""
    if item.get("status") == "disputed":
        out += " [disputed]"
    if item.get("level") == "locked":
        out += " [locked]"
    return out


def _why_short(why) -> str:
    entries = [str(w) for w in (why or []) if w]
    return ",".join(entries[:2]) if entries else "-"


def _card(item: dict, body: str) -> str:
    head = (f"- `{item.get('memory_id')}` {item.get('type')}/"
            f"{item.get('level') or 'normal'}{_flags(item)}"
            f" [{item.get('scope') or 'general'}]")
    if body:
        return f"{head} — {body} Why: {_why_short(item.get('why'))}."
    return f"{head} Why: {_why_short(item.get('why'))}."


def detail_payload(conn, mid: str, *, evidence: bool = False,
                   edges: bool = False, lineage: bool = False,
                   assets: bool = False) -> dict | None:
    """ID-first drill-down payload (plan P4): the full canonical source
    for ONE memory — full text plus metadata, optionally its evidence
    rows, typed edges, supersedes/derived_from lineage, and attached
    asset cards. Asset cards carry metadata ONLY (never bytes; PLAN
    file/image memory §9: originals load on explicit request) and no
    filesystem state — availability enrichment is application-side."""
    row = conn.execute(
        "SELECT type, text, status, level, scope, semantic_key, recorded_at"
        " FROM memory_nodes WHERE memory_id=? AND status IN"
        " ('active','disputed')", (mid,)).fetchone()
    if row is None:
        return None
    out = {"memory_id": mid, "type": row[0], "text": row[1],
           "status": row[2], "level": row[3], "scope": row[4],
           "semantic_key": row[5], "recorded_at": row[6]}
    if evidence:
        out["evidence"] = [
            {"evidence_id": r[0], "kind": r[1], "locator": r[2], "note": r[3]}
            for r in conn.execute(
                "SELECT e.evidence_id, e.kind, e.locator, e.note"
                " FROM memory_evidence_links l"
                " JOIN memory_evidence e ON e.evidence_id = l.evidence_id"
                " WHERE l.memory_id=? ORDER BY e.evidence_id", (mid,))]
    if assets:
        out["assets"] = [
            {"digest": r[0], "role": r[1], "ordinal": r[2],
             "link_caption": r[3], "media_type": r[4],
             "caption": r[5], "meaning": r[6], "sensitivity": r[7],
             "byte_size": r[8]}
            for r in conn.execute(
                "SELECT l.digest, l.role, l.ordinal, l.caption,"
                " a.media_type, a.caption, a.meaning,"
                " json_extract(a.payload_json, '$.sensitivity'),"
                " json_extract(a.payload_json, '$.byte_size')"
                " FROM memory_asset_links l"
                " JOIN memory_assets a ON a.digest = l.digest"
                " WHERE l.memory_id=?"
                " ORDER BY l.ordinal, l.role, l.digest", (mid,))]
    if edges:
        out["edges"] = [
            {"src": r[0], "dst": r[1], "relation": r[2]}
            for r in conn.execute(
                "SELECT src, dst, relation FROM memory_edges"
                " WHERE src=? OR dst=? ORDER BY relation, src, dst",
                (mid, mid))]
    if lineage:
        from . import lineage as lineage_mod

        out["lineage"] = {
            "successors": lineage_mod.successors(conn, mid),
            "predecessors": lineage_mod.predecessors(conn, mid)}
    return out


def allocate_data_items(chosen: list[dict], budget_tokens: int, *,
                        mandatory=frozenset(),
                        protected_ids=frozenset(),
                        counter=count_tokens,
                        summary_cap: int = SUMMARY_CAP) -> dict:
    """The shared allocation core over DATA representations (no card
    markup) — the ladder `bundle()` delegates to: full -> summary ->
    reference, omitted tail with count and reason. Mandatory items can be
    downgraded but never omitted (plan Invariants 4-5): when even the
    reference floor does not fit, the mandatory item rides as a reference
    and the run is marked as (internal) overflow.
    """
    out: list[dict] = []
    spent, omitted = 0, 0
    for rank, item in enumerate(chosen):
        mid = item.get("memory_id")
        manda = mid in mandatory
        text = str(item.get("text") or "")
        mode = body = None
        cost = 0
        if text and spent + counter(text) <= budget_tokens:
            mode, body, cost = "full", text, counter(text)
        elif text and not _requires_complete_text(item, mandatory=manda or mid in protected_ids):
            extract = summarize(text, summary_cap, counter)
            if extract and spent + counter(extract) <= budget_tokens:
                mode, body, cost = "summary", extract, counter(extract)
        if mode is None and (spent + REFERENCE_COST_FLOOR <= budget_tokens
                             or manda):
            mode, body, cost = "reference", None, REFERENCE_COST_FLOOR
        if mode is None:
            omitted += 1
            continue
        spent += cost
        out.append({**item, "text": body, "content_mode": mode, "rank": rank})
    return {"items": out,
            "omitted": {"count": omitted,
                        "reason": "token budget" if omitted else None}}


class ContextPackager:
    """Renders already-ranked items into a budgeted agent-facing envelope
    (Markdown + JSON-ready records). Holds only the replayed connection and
    optional as_of — retrieval policy stays in RetrievalService."""

    def __init__(self, conn, as_of=None):
        self.conn = conn
        self.as_of = as_of

    # -- conflict-group closure (plan Invariant 4) ----------------------
    def _conflict_closure(self, disputed_ids,
                          allowed_ids: set[str]) -> list[set[str]]:
        """All sides of every recallable conflict group touched by the
        selection, including members outside the result set but never
        outside the retrieval layer's hard-filtered allowance. Reuses
        BundleBuilder._conflict_groups for the grouping semantics."""
        if not disputed_ids:
            return []
        from .bundle import BundleBuilder
        keys: set[str] = set()
        for mid in sorted(set(disputed_ids)):
            row = self.conn.execute(
                "SELECT semantic_key FROM memory_nodes WHERE memory_id=?"
                " AND status='disputed' AND semantic_key IS NOT NULL",
                (mid,)).fetchone()
            if row:
                keys.add(str(row[0]))
        if not keys:
            return []
        pool = set(disputed_ids) & allowed_ids
        for key in sorted(keys):
            pool.update(str(r[0]) for r in self.conn.execute(
                "SELECT memory_id FROM memory_nodes WHERE semantic_key=?"
                " AND status='disputed'", (key,))
                if str(r[0]) in allowed_ids)
        return BundleBuilder(self.conn, self.as_of)._conflict_groups(
            sorted(pool))

    def _node_item(self, mid: str, why: list[str]) -> dict | None:
        row = self.conn.execute(
            "SELECT type, text, status, level, scope FROM memory_nodes"
            " WHERE memory_id=?", (mid,)).fetchone()
        if row is None:
            return None
        return {"memory_id": mid, "text": row[1], "type": row[0],
                "status": row[2], "level": row[3], "scope": row[4],
                "why": why}

    # -- packaging -------------------------------------------------------
    def package(self, items, *, query: str, budget_tokens: int = 800,
                detail: str = "compact", max_results: int | None = 4,
                mandatory_ids=(), allowed_ids=None, counter=None,
                counter_identity: str | None = None,
                title: str = "Search",
                summary_provider=None, preamble: str = "",
                epilogue: str = "") -> dict:
        """Render already-ranked items into a budgeted envelope.

        ``title`` labels the Markdown header (``Search``/``Recall``).
        ``summary_provider`` (plan P3) is an optional
        ``callable(text) -> str`` consulted when query extraction has no
        lexical anchor, before the generic deterministic extract. The derived
        summary cache supplies it; its output is
        still counted and budgeted like any other body, so a bad or
        oversized provider can never break the budget contract.
        ``preamble``/``epilogue`` are trusted consumer framing included in
        the same output budget. Query extracts are computed independently
        of the generic content-only summary cache.
        Protected statements (rules/preferences/procedures, locked, mandatory
        and explicit-user sources) use only full text or a reference even in
        compact mode; no cached or query extract may detach their conditions.
        """
        if detail not in ("compact", "full"):
            raise ValueError("detail must be 'compact' or 'full'")
        raw_items = [dict(i) for i in items]
        explicit = set(mandatory_ids)
        visible_ids = ({str(mid) for mid in allowed_ids}
                       if allowed_ids is not None else
                       {str(i.get("memory_id")) for i in raw_items
                        if i.get("memory_id") is not None})
        if allowed_ids is not None:
            raw_items = [item for item in raw_items if item.get("memory_id") in visible_ids]
        candidates = len(raw_items)

        state = {"fallback": False}
        if counter is None:
            def count(text):
                return count_tokens(text)
            identity = COUNTER_IDENTITY
        else:
            hook = counter

            def count(text, _hook=hook):
                try:
                    value = _hook(text)
                    if type(value) is not int:
                        raise TypeError("counter must return an integer")
                    value = int(value)
                    if value < 0 or (str(text) and value == 0):
                        raise ValueError("counter returned an invalid cost")
                    return value
                except Exception:            # noqa: BLE001 — plan
                    state["fallback"] = True  # Invariant 8 fallback
                    return count_tokens(text)
            identity = counter_identity or "custom-counter"

        def fallback_retry():
            """A hook failure invalidates all earlier custom counts.

            Re-run the complete allocation with the deterministic counter so
            one package never mixes two accounting systems.
            """
            retried = self.package(
                raw_items, query=query, budget_tokens=budget_tokens,
                detail=detail, max_results=max_results,
                mandatory_ids=explicit, allowed_ids=visible_ids,
                counter=None, title=title, summary_provider=summary_provider,
                preamble=preamble, epilogue=epilogue)
            retried["envelope"]["counter"] = identity + " (fallback)"
            return retried

        # mandatory closure: explicit ids + locked + exact provider hits,
        # then conflict groups (every side, added as references)
        for it in raw_items:
            it["_mandatory"] = (it.get("memory_id") in explicit
                                or it.get("level") == "locked"
                                or _is_exact(it.get("why")))
        disputed_selected = [i["memory_id"] for i in raw_items
                             if i.get("status") == "disputed"]
        groups = self._conflict_closure(disputed_selected, visible_ids)
        protected_conflicts = set().union(*groups) if groups else set()
        for it in raw_items:
            if it["memory_id"] in protected_conflicts or it.get("status") == "disputed":
                it["_mandatory"] = True
        extras: list[dict] = []
        seen = {i.get("memory_id") for i in raw_items}
        for group in sorted(groups, key=lambda g: min(g)):
            for mid in sorted(group):
                if mid in seen:
                    continue
                node = self._node_item(mid, ["conflict:group"])
                if node is not None:
                    node["_mandatory"] = True
                    extras.append(node)
                    seen.add(mid)
        conflict_added = len(extras)

        # result-limit slicing: normal cards capped, mandatory ride along
        selected: list[dict] = []
        limit_dropped: list[dict] = []
        if max_results is None:
            selected = list(raw_items)
        else:
            normal_taken = 0
            for it in raw_items:
                if it["_mandatory"] or normal_taken < max(0, max_results):
                    selected.append(it)
                    if not it["_mandatory"]:
                        normal_taken += 1
                else:
                    limit_dropped.append(it)
        selected.extend(extras)
        omitted_limit = len(limit_dropped)

        # Protected statements are whole-text-or-reference, never an extract
        # that could separate a permission from its later conditions. This is
        # a rendering safeguard, not an authorization or ranking decision.
        protected_ids = {it.get("memory_id") for it in selected
                         if _requires_complete_text(it, mandatory=it["_mandatory"])}
        missing = {it["memory_id"] for it in selected
                   if it.get("memory_id") is not None and it["memory_id"] not in protected_ids}
        # Standalone formatting also accepts a bare in-memory connection.
        # Only a genuinely absent node object skips canonical supplementation;
        # malformed schemas and every other SQLite failure still propagate.
        if missing and self.conn.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='memory_nodes'").fetchone() is not None:
            from .providers import _id_batches

            for batch in _id_batches(self.conn, missing):
                marks = ",".join("?" for _ in batch)
                protected_ids.update(mid for mid, kind, level, status, source in self.conn.execute(
                    f"SELECT memory_id,type,level,status,source FROM memory_nodes WHERE memory_id IN ({marks})",
                    tuple(batch)) if _requires_complete_text(
                        {"type": kind, "level": level, "status": status, "source": source}))
        for it in selected:
            it["_protected"] = it.get("memory_id") in protected_ids

        unlimited = budget_tokens is None or budget_tokens <= 0
        label = f"{title}: {query}" if query and query.strip() else title
        envelope_reserve = 0
        if not unlimited:
            worst_header = f"# {label} — 999 shown / 999 candidates"
            worst_footer = "Omitted: 999 by result limit; 999 by token budget."
            worst_drill = f"Drill down: `recall --id {'x' * 24}`."
            envelope_reserve = (count(worst_header) + count(worst_footer)
                                + count(worst_drill) + SAFETY_MARGIN)
            envelope_reserve += sum(count(part) for part in (preamble, epilogue) if part)
            if budget_tokens <= envelope_reserve:
                markdown = (f"# {label}\n\n(output budget"
                            f" {budget_tokens} is below the minimum envelope"
                            f" {envelope_reserve})")
                result = {
                    "markdown": markdown,
                    "items": [],
                    "envelope": {
                        "budget_tokens": budget_tokens,
                        "actual_tokens": count(markdown),
                        "counter": identity + (" (fallback)"
                                               if state["fallback"] else ""),
                        "budget_overflow": False,
                        "error": "budget below envelope reserve",
                        "envelope_reserve": envelope_reserve,
                        "full": 0, "summary": 0, "reference": 0,
                        "rendered": 0, "candidates": candidates,
                        "conflict_added": conflict_added,
                        "omitted": {"result_limit": omitted_limit,
                                    "token_budget": len(selected)},
                    },
                }
                return fallback_retry() if state["fallback"] else result
        item_budget = (budget_tokens - envelope_reserve
                       if not unlimited else None)

        # progressive allocation (plan §4). Overflow mode (plan §5): when
        # any mandatory item cannot ride its smallest representation inside
        # the budget, allocation restarts with every mandatory item at its
        # smallest reference card and NO optional items.
        prepared_query = None

        def reps(it: dict):
            from .excerpt import prepare_excerpt_query, query_excerpt

            nonlocal prepared_query

            body_full = sanitize_body(it.get("text"))
            if it["_protected"]:
                if body_full:
                    yield "full", body_full
                yield "reference", ""
                return
            # Default counting is pure: yield the full card before preparing
            # representations the allocator may never request. Explicit hooks
            # retain their historical eager count/failure ordering.
            lazy_full = detail == "full" and counter is None
            if lazy_full and body_full:
                yield "full", body_full
            raw = str(it.get("text") or "")
            if body_full and prepared_query is None:
                prepared_query = prepare_excerpt_query(query)
            extract = query_excerpt(raw, query, cap_tokens=SUMMARY_CAP, counter=count,
                                    _prepared=prepared_query)
            if extract is not None:
                body_summary = extract  # empty = unsafe to shorten: reference only
            else:
                body_summary = ""
                if summary_provider is not None and raw:
                    try:
                        body_summary = sanitize_body(summary_provider(raw))
                    except Exception:      # noqa: BLE001 — cache failure must
                        body_summary = ""  # never break packaging
                if not body_summary:
                    body_summary = summarize(raw, SUMMARY_CAP, count)
            if detail == "full" and not lazy_full and body_full:
                yield "full", body_full
            if body_summary:
                yield "summary", body_summary
            yield "reference", ""

        def allocate(overflow_mode: bool):
            rendered: list[dict] = []
            card_tokens: list[int] = []
            spent = 0
            overflow = False
            counts = {"full": 0, "summary": 0, "reference": 0}
            omitted_budget = 0
            for it in selected:
                if overflow_mode:
                    if not it["_mandatory"]:
                        omitted_budget += 1
                        continue
                    card = _card(it, "")
                    mode, body, cost = "reference", "", count(card)
                    overflow = True
                else:
                    taken = None
                    for mode, body in reps(it):
                        card = _card(it, body)
                        cost = count(card)
                        if unlimited or spent + cost <= item_budget:
                            taken = (mode, body, card, cost)
                            break
                    if taken is None:
                        if it["_mandatory"]:
                            card = _card(it, "")
                            taken = ("reference", "", card, count(card))
                            overflow = True
                        else:
                            omitted_budget += 1
                            continue
                    mode, body, card, cost = taken
                spent += cost
                counts[mode] += 1
                card_tokens.append(cost)
                rendered.append({
                    "memory_id": it.get("memory_id"),
                    "type": it.get("type"), "level": it.get("level"),
                    "status": it.get("status"), "scope": it.get("scope"),
                    "why": list(it.get("why") or []),
                    "content_mode": mode,
                    "text": body if mode in ("full", "summary") else None,
                    "mandatory": bool(it["_mandatory"]),
                    "card": card,
                })
            return rendered, counts, card_tokens, omitted_budget, overflow

        rendered, counts, card_tokens, omitted_budget, overflow = allocate(False)
        if overflow:
            rendered, counts, card_tokens, omitted_budget, overflow = \
                allocate(True)

        def render(rlist, ovr) -> str:
            header = (f"# {label} — {len(rlist)} shown"
                      f" / {candidates} candidates")
            lines = [header, ""]
            if preamble:
                lines.extend([preamble, ""])
            lines.extend(r["card"] for r in rlist)
            lines.append("")
            clauses = []
            if omitted_limit:
                clauses.append(f"{omitted_limit} by result limit")
            if omitted_budget:
                clauses.append(f"{omitted_budget} by token budget")
            lines.append("Omitted: " + ("; ".join(clauses) if clauses
                                        else "none") + ".")
            if ovr:
                lines.append("Budget overflow: mandatory references exceed"
                             " the token budget; narrow the scope or drill"
                             " down by ID.")
            if rlist:
                lines.append(f"Drill down: `recall --id"
                             f" {rlist[0]['memory_id']}`.")
            if epilogue:
                lines.extend(["", epilogue])
            return "\n".join(lines)

        markdown = render(rendered, overflow)
        # serialized-output guard (plan §6): if actual exceeds the budget
        # without declared overflow, degrade the last summary to a reference
        # (bounded retries) before accepting the envelope.
        if not unlimited and not overflow:
            while (count(markdown) > budget_tokens
                   and any(r["content_mode"] == "summary" for r in rendered)):
                for r in reversed(rendered):
                    if r["content_mode"] == "summary":
                        r["content_mode"] = "reference"
                        r["text"] = None
                        r["card"] = _card(r, "")
                        counts["summary"] -= 1
                        counts["reference"] += 1
                        break
                markdown = render(rendered, overflow)
        actual = count(markdown)
        if not unlimited and actual > budget_tokens:
            overflow = True
            markdown = render(rendered, True)
            actual = count(markdown)

        result = {
            "markdown": markdown,
            "items": [{k: v for k, v in r.items() if k != "card"}
                      for r in rendered],
            "envelope": {
                "budget_tokens": budget_tokens,
                "actual_tokens": actual,
                "counter": identity + (" (fallback)" if state["fallback"]
                                       else ""),
                "budget_overflow": overflow,
                "full": counts["full"], "summary": counts["summary"],
                "reference": counts["reference"],
                "card_tokens": card_tokens,
                "rendered": len(rendered), "candidates": candidates,
                "conflict_added": conflict_added,
                "omitted": {"result_limit": omitted_limit,
                            "token_budget": omitted_budget},
            },
        }
        return fallback_retry() if state["fallback"] else result
