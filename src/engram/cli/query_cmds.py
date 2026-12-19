"""Read-side query commands: recall / score / search / loop.

`search` and `recall` are agent-facing context paths: both render through
the ONE shared context packager (query.context, plan
PLAN-search-context-efficiency P2/P4) — compact bounded Markdown by
default, explicit budgets, ID-first drill-down. The unlimited full path
survives only as an explicit opt-in (`--budget-tokens 0 --detail full`)."""


from __future__ import annotations

import json
import sys
from datetime import UTC, datetime

from .. import read_snapshot as read_snapshot_mod
from .. import replay as replay_mod
from ..query import retrieval as retrieval_mod
from ..query import scoring as scoring_mod
from .common import _print_json


def register_recall(sub):
    p_recall = sub.add_parser(
        "recall", help="budgeted trigram FTS search (query >= 3 chars),"
                       " or single-ID detail via --id")
    p_recall.add_argument("--ledger", default="ledger")
    p_recall.add_argument("--limit", type=int, default=5)
    p_recall.add_argument("--budget-tokens", type=int, default=800,
                          help="output token budget (0/negative ="
                               " unlimited; the --id detail path is"
                               " unbudgeted by design)")
    p_recall.add_argument("--max-results", type=int, default=None,
                          help="rendered card cap (default: --limit)")
    p_recall.add_argument("--format", choices=("markdown", "json"),
                          default="markdown")
    p_recall.add_argument("--no-summary-cache", action="store_true",
                          help="skip the derived summary sidecar (pure"
                               " read-only deterministic extract)")
    p_recall.add_argument("--id", default=None,
                          help="single-memory drill-down: full text plus"
                               " metadata (no broad candidate generation)")
    p_recall.add_argument("--with-evidence", action="store_true",
                          help="--id only: evidence rows backing the memory")
    p_recall.add_argument("--with-edges", action="store_true",
                          help="--id only: typed edges (both directions)")
    p_recall.add_argument("--with-lineage", action="store_true",
                          help="--id only: supersedes/derived_from lineage")
    p_recall.add_argument("--with-assets", action="store_true",
                          help="--id only: attached asset cards"
                               " (metadata + availability; bytes load"
                               " only via `engram asset export`)")
    p_recall.add_argument("query", nargs="?")


def register_score(sub):
    p_score = sub.add_parser("score", help="query-time scoring of recallable memories")
    p_score.add_argument("--ledger", default="ledger")
    p_score.add_argument("--as-of", default=None,
                         help="explicit scoring instant (ISO); default: now")
    p_score.add_argument("--limit", type=int, default=10)
    p_score.add_argument("--mode", default="live",
                         choices=scoring_mod.SCORING_MODES,
                         help="live: empirical half-life blend (ADR 0016);"
                              " v2-parity: static volatility table")


def register_search(sub):
    p_search = sub.add_parser(
        "search", help="budgeted context search (compact summaries by"
                       " default; full text only via --detail full)")
    p_search.add_argument("--ledger", default="ledger")
    p_search.add_argument("--limit", type=int, default=None,
                          help="retrieval candidate limit (default 8);"
                               " without --max-results it also raises the"
                               " rendered card cap")
    p_search.add_argument("--max-results", type=int, default=None,
                          help="rendered card cap (default 4)")
    p_search.add_argument("--budget-tokens", type=int, default=800,
                          help="output token budget (default 800;"
                               " 0/negative = unlimited)")
    p_search.add_argument("--detail", choices=("compact", "full"),
                          default="compact",
                          help="compact: summaries/references; full: full"
                               " text within the same budget")
    p_search.add_argument("--trace", action="store_true",
                          help="append bounded retrieval diagnostics"
                               " (markdown) or the full trace (json)")
    p_search.add_argument("--format", choices=("markdown", "json"),
                          default="markdown")
    p_search.add_argument("--no-summary-cache", action="store_true",
                          help="skip the derived summary sidecar (pure"
                               " read-only deterministic extract)")
    p_search.add_argument("--query-strategy", choices=("phrase", "trigram-or", "jieba-or"),
                          default="trigram-or",
                          help="lexical strategy (default: phrase-first with deterministic OR fallback)")
    p_search.add_argument("--relative-floor", type=float, default=0.)
    p_search.add_argument("--overfetch", type=int, choices=(1, 2, 3, 4), default=1)
    p_search.add_argument("--fusion-limit", type=int, default=0)
    p_search.add_argument("--validity", choices=("all", "at"), default="all")
    p_search.add_argument("--as-of", default=None, help="timezone-aware validity evaluation time")
    p_search.add_argument("--scope", action="append", default=None,
                          help="exact scope namespace (repeatable; union; default all scopes)")
    p_search.add_argument("--scope-prefix", action="append", default=None,
                          help="namespace root and slash descendants (repeatable; union with --scope)")
    query = p_search.add_mutually_exclusive_group(required=True)
    query.add_argument("query", nargs="?")
    query.add_argument("--query", dest="named_queries", metavar="QUERY",
                       action="append", default=[],
                       help="search text (also accepted as a positional argument)")


def register_loop(sub):
    p_loop = sub.add_parser('loop', help='RSI receipt analysis and consolidation priority (read-only)')
    p_loop.add_argument('--ledger', default='ledger')
    p_loop.add_argument('--as-of', default=None)


def _caps(args, parser):
    """Flag migration rule (plan r2): --max-results bounds rendered cards;
    an explicit --limit without --max-results raises the cap with it."""
    retrieval_limit = args.limit if args.limit is not None else 8
    if retrieval_limit < 1:
        parser.error("--limit must be >= 1")
    if args.max_results is not None:
        if args.max_results < 0:
            parser.error("--max-results must be >= 0")
        render_cap = args.max_results
    else:
        render_cap = args.limit if args.limit is not None else 4
    return retrieval_limit, render_cap


def _print_detail(payload, *, fmt):
    if fmt == "json":
        _print_json(payload, pretty=True)
        return
    mid = payload["memory_id"]
    flag = ""
    if payload["status"] == "disputed":
        flag = " [disputed]"
    if payload["level"] == "locked":
        flag += " [locked]"
    meta = [f"status={payload['status']}"]
    if payload.get("semantic_key"):
        meta.append(f"semantic_key={payload['semantic_key']}")
    if payload.get("recorded_at"):
        meta.append(f"recorded={payload['recorded_at']}")
    print(f"# Recall: {mid}\n")
    print(f"- `{mid}` {payload['type']}/{payload['level']}{flag}"
          f" [{payload['scope'] or 'general'}] — " + ", ".join(meta))
    print("\n## Text\n")
    print(payload["text"])
    if payload.get("evidence"):
        print("\n## Evidence\n")
        for row in payload["evidence"]:
            note = f" — {row['note']}" if row.get("note") else ""
            print(f"- `{row['evidence_id']}` {row['kind']}"
                  f" ({row['locator']}){note}")
    if payload.get("edges"):
        print("\n## Edges\n")
        for row in payload["edges"]:
            arrow = "->" if row["src"] == mid else "<-"
            other = row["dst"] if row["src"] == mid else row["src"]
            print(f"- {arrow} `{other}` ({row['relation']})")
    if payload.get("assets"):
        print("\n## Assets\n")
        for card in payload["assets"]:
            note = f" — {card['caption'] or card['link_caption']}" \
                if (card.get("caption") or card.get("link_caption")) else ""
            restricted = " [restricted]" \
                if card.get("sensitivity") == "restricted" else ""
            print(f"- `{card['digest'][:17]}…` {card['role']}"
                  f" ({card.get('media_type') or '?'},"
                  f" {card.get('availability')}){restricted}{note}")
        print("  (bytes load only via `engram asset export <digest>`)")
    if payload.get("lineage"):
        print("\n## Lineage\n")
        for succ in payload["lineage"]["successors"]:
            print(f"- superseded by `{succ['src']}` ({succ['relation']})")
        for pred in payload["lineage"]["predecessors"]:
            print(f"- replaces `{pred['dst']}` ({pred['relation']})")


def _summary_provider(led, args):
    """Load the derived sidecar only when a generic summary is requested.

    A query excerpt or a fitting full card needs no sidecar read. Once a cache
    fails, disable it for this request; the packager owns deterministic fallback.
    Lives in the application layer — derived-state file I/O, not query
    logic (§8.2: query never touches the filesystem)."""
    if getattr(args, "no_summary_cache", False):
        return None
    provider = None
    failed = False

    def summary_for(text):
        nonlocal provider, failed
        if failed:
            return ""
        try:
            if provider is None:
                from .. import paths as paths_mod
                from ..application.summary_cache import SummaryCache

                provider = SummaryCache(paths_mod.derived_root(led)).summary_for
            return provider(text)
        except Exception:  # one failure disables this optional cache
            failed = True
            raise

    return summary_for


def run_recall(args, led, parser, ai_config=None):
    from ..query.context import ContextPackager

    if args.id is not None:
        if args.query:
            parser.error("pass either --id or a query, not both")
        conn, _ = read_snapshot_mod.read_snapshot(led)
        try:
            from ..query.context import detail_payload

            payload = detail_payload(
                conn, args.id, evidence=args.with_evidence,
                edges=args.with_edges, lineage=args.with_lineage,
                assets=args.with_assets)
            if payload is None:
                print(f"(no recallable memory `{args.id}`)")
                return
            if args.with_assets:
                # availability is machine-local state — enrich outside
                # the query layer (§8.2: query never touches the FS)
                from ..application import assets as assets_mod

                for card in payload.get("assets") or []:
                    card["availability"] = assets_mod.availability_of(
                        led, card["digest"])
                    if card.get("sensitivity") == "restricted":
                        card.pop("caption", None)
                        card.pop("meaning", None)
                        card.pop("link_caption", None)
            _print_detail(payload, fmt=args.format)
        finally:
            conn.close()
        return
    if not args.query:
        parser.error("recall needs a query (>= 3 chars) or --id MID")
    if len(args.query) < 3:
        parser.error("recall query needs at least 3 characters (trigram),"
                     " or use --id MID")
    conn, _ = read_snapshot_mod.read_snapshot(led)
    try:
        hits = retrieval_mod.fts_search(conn, args.query, args.limit)
        items = [{"memory_id": mid, "rrf": 0.0, "why": ["fts"], "text": text,
                  "type": mtype, "status": status, "level": level,
                  "scope": scope}
                 for mid, mtype, level, status, scope, text in hits]
        render_cap = (args.max_results if args.max_results is not None
                      else args.limit)
        packager = ContextPackager(conn)
        packed = packager.package(
            items, query=args.query, budget_tokens=args.budget_tokens,
            max_results=render_cap, title="Recall",
            allowed_ids=retrieval_mod.RetrievalService(conn).allowed_ids(),
            summary_provider=_summary_provider(led, args))
        if args.format == "json":
            _print_json({"query": args.query, "items": packed["items"],
                         "envelope": packed["envelope"]}, pretty=True)
        else:
            print(packed["markdown"])
    finally:
        conn.close()


def run_score(args, led, parser, ai_config=None):
    as_of = scoring_mod.normalize_as_of(
        args.as_of) if args.as_of else datetime.now(UTC)
    conn, _ = replay_mod.replay(led)
    ranked = scoring_mod.rank(conn, as_of, limit=args.limit, mode=args.mode)
    if not ranked:
        print("(nothing recallable)")
    for s in ranked:
        g, v = s["gate"], s["value"]
        print(f"- [`{s['memory_id']}`] score={s['score']:.4f}"
              f" gate={s['gate_product']:.4f}"
              f" (st={g['status']} cf={g['confidence']}"
              f" ev={g['evidence']} au={g['authority']}"
              f" fr={g['freshness']} hl={s['half_life']['days']:.1f}d"
              f" ad={g['adoption']})"
              f" V={v['V']:.4f} (q={v['q']} i={v['i']} a={v['a']} u={v['u']})"
              f" · as_of {as_of.isoformat(timespec='seconds')}")
    conn.close()


def run_search(args, led, parser, ai_config=None):
    from ..query.analysis import RetrievalConfig, analyze
    from ..query.context import ContextPackager
    from ..query.request import QueryContext
    from ..tokenize import query_tokenizer

    if len(args.named_queries) > 1:
        parser.error("pass --query only once")
    q = (args.query if args.query is not None else args.named_queries[0]).strip()
    if not q:
        parser.error("search query must be nonempty")
    retrieval_limit, render_cap = _caps(args, parser)
    try:
        context = QueryContext.from_inputs(scopes=args.scope,
                                           scope_prefixes=getattr(args, "scope_prefix", None),
                                           validity=args.validity,
                                           as_of=args.as_of)
        config = RetrievalConfig(strategy=args.query_strategy, validity_mode=args.validity,
                                 relative_floor=args.relative_floor,
                                 overfetch=args.overfetch, fusion_limit=args.fusion_limit)
        config.budgets(retrieval_limit)
        tokenizer = query_tokenizer(config.strategy)
        analysis = analyze(q, config, tokenizer)
    except ValueError as exc:
        parser.error(str(exc))
    if analysis["degraded_reason"]:
        print(analysis["degraded_reason"], file=sys.stderr)
    conn, _ = read_snapshot_mod.read_snapshot(led)
    try:
        # P1-1.7: unified RetrievalService — hard filters first, exact +
        # FTS seed providers, RRF fusion, RetrievalTrace (same contract
        # as /api/search and /api/retrieve). P2: rendering goes through
        # the shared context packager — retrieval membership/order is
        # final here; only representation is budgeted.
        service = retrieval_mod.RetrievalService(
            conn, fingerprint=None,
            as_of=context.as_of, config=config, tokenizer_hook=tokenizer)
        trace = service.retrieve(q, limit=retrieval_limit, scopes=context.scopes,
                                 scope_prefixes=context.scope_prefixes)
        packager = ContextPackager(conn, as_of=service.as_of)
        packed = packager.package(
            trace["fused"], query=q, budget_tokens=args.budget_tokens,
            detail=args.detail, max_results=render_cap,
            allowed_ids=service.allowed_ids(scopes=context.scopes,
                                            scope_prefixes=context.scope_prefixes),
            summary_provider=_summary_provider(led, args))
        if args.format == "json":
            payload = {"query": q, "as_of": trace["as_of"],
                       "items": packed["items"],
                       "envelope": packed["envelope"],
                       "context": context.metadata()}
            if args.trace:
                payload["trace"] = trace
            _print_json(payload, pretty=True)
        else:
            print(packed["markdown"])
            if args.trace:
                # bounded diagnostics only — provider hit arrays and raw
                # scores stay out of the normal agent prompt (plan
                # Invariant 7)
                diag = {"providers": [{"name": p["name"], "count": p["count"],
                                       "budget": p["budget"]}
                                      for p in trace["providers"]],
                        "params": {k: trace["params"].get(k)
                                   for k in ("rrf_k", "limit", "vector")}}
                print("\n```json\n"
                      + json.dumps(diag, ensure_ascii=False, sort_keys=True)
                      + "\n```")
    finally:
        conn.close()


def run_loop(args, led, parser, ai_config=None):
    from ..loop import report
    _print_json(report(led, args.as_of), pretty=True)


PARSERS = {
    "recall": register_recall,
    "score": register_score,
    "search": register_search,
    "loop": register_loop,
}

RUNS = {
    "recall": run_recall,
    "score": run_score,
    "search": run_search,
    "loop": run_loop,
}
