"""Projection and run commands: replay / render / memory / l2-check / verify / dream / deepdream / adjudication-recovery / embed."""


from __future__ import annotations

import json
import sys
from pathlib import Path

from .. import paths as paths_mod
from .. import render as render_mod
from .. import replay as replay_mod
from .. import semantic_input
from .. import verify as verify_mod
from ..consumer import DEFAULT_MEMORY_TOKENS, DEFAULT_WATCHLIST_SAMPLES
from .common import (
    _external_parents,
    _print_json,
    _print_run_stats,
    _rejected,
    _resume_preflight_checked,
)

# Default baseline character budget for the agent-facing ``memory`` command:
# large baselines dominated agent context (a 2026-09-10 session measured a
# 53k-char render, 73% of it watchlist pairs). Locked/core rows are never
# budgeted away; agent drill-down stays behind search/recall commands.
DEFAULT_MEMORY_BUDGET = 6000


def register_replay(sub):
    p_replay = sub.add_parser("replay", help="materialize ledger into sqlite")
    p_replay.add_argument("--ledger", default="ledger")
    p_replay.add_argument("--derived-root", default=None,
                          help="derived artifacts root (default:"
                               " <ledger-parent>/.cache/engram)")
    p_replay.add_argument("--db", default=None,
                          help="sqlite path (default:"
                           " <derived-root>/memory.db)")


def register_render(sub):
    p_render = sub.add_parser("render", help="render Memory.md projection")
    p_render.add_argument("--ledger", default="ledger")
    p_render.add_argument("--derived-root", default=None,
                          help="derived artifacts root (default:"
                               " <ledger-parent>/.cache/engram)")
    p_render.add_argument("--out", default=None,
                          help="output path (default:"
                           " <derived-root>/views/Memory.md)")
    p_render.add_argument("--budget", type=int, default=None,
                          help="approximate character budget for normal memories")


def register_memory(sub):
    p_memory = sub.add_parser(
        "memory", help="render fresh Dream baseline + hot view, with safe fallback")
    p_memory.add_argument("--ledger", default="ledger")
    p_memory.add_argument("--derived-root", default=None)
    p_memory.add_argument("--budget", type=int,
                          default=None,
                          help="legacy approximate character budget for baseline"
                               " rows; locked/core always kept"
                               " (0 or negative = unlimited; cannot combine"
                               " with token budget, scope, validity or JSON)")
    p_memory.add_argument("--budget-tokens", type=int, default=None,
                          help=f"whole Markdown response token budget (default {DEFAULT_MEMORY_TOKENS};"
                               " 0 or negative = unlimited; JSON metadata counted separately)")
    p_memory.add_argument("--scope", action="append", default=None,
                          help="exact memory scope; repeat to include several scopes")
    p_memory.add_argument("--scope-prefix", action="append", default=None,
                          help="namespace root and slash descendants; union with --scope")
    p_memory.add_argument("--validity", choices=("all", "at"), default="all")
    p_memory.add_argument("--as-of", default=None,
                          help="timezone-aware validity evaluation time")
    p_memory.add_argument("--detail", choices=("compact", "full"), default="compact")
    p_memory.add_argument("--format", choices=("markdown", "json"), default="markdown")
    p_memory.add_argument("--watchlist-samples", type=int, metavar="N",
                          default=None,
                          help="legacy view: example pairs per watchlist reason"
                               f" (default {DEFAULT_WATCHLIST_SAMPLES};"
                               " negative = list every pair; cannot combine"
                               " with token/scope/time/JSON options)")


def register_l2_check(sub):
    p_l2 = sub.add_parser(
        "l2-check", help="validate an L2 response against the current package")
    p_l2.add_argument("--ledger", default="ledger")
    p_l2.add_argument("--derived-root", default=None)
    p_l2.add_argument("--request", required=True)
    p_l2.add_argument("--response", required=True)


def register_verify(sub):
    p_verify = sub.add_parser("verify", help="integrity + determinism")
    p_verify.add_argument("--ledger", default="ledger")
    p_verify.add_argument("--external-parent", action="append", default=[],
                          help="allowlisted pre-migration parent id"
                               " (repeatable / comma-separated)")


def register_ream(sub):
    p_dream = sub.add_parser(
        "dream", help="dream stage v1: vector candidates + cosine gates,"
                      " emit baseline package + Memory.md (appends nothing)")
    p_dream.add_argument("--ledger", default="ledger")
    p_dream.add_argument("--check", action="store_true", help="report scheduling facts without running Dream")
    p_dream.add_argument("--min-changes", type=int, default=1)
    p_dream.add_argument("--derived-root", default=None,
                         help="derived artifacts root (default:"
                              " <ledger-parent>/.cache/engram)")
    p_dream.add_argument("--backend", default=None,
                         choices=["qwen3-gguf", "agent", "api"],
                         help="embedding backend (default qwen3-gguf; the"
                              " skill wrapper forwards the local config's"
                              " embed_backend here)")
    p_dream.add_argument("--resume-run-id", default=None, metavar="RUN_ID",
                         help="continue an eligible interrupted Dream run")


def register_deepdream(sub):
    p_dd = sub.add_parser(
        "deepdream", help="full ledger audit from a frozen input set;"
                          " --audit-only or --consolidate")
    p_dd.add_argument("--ledger", default="ledger")
    p_dd.add_argument("--derived-root", default=None,
                      help="derived artifacts root (default:"
                           " <ledger-parent>/.cache/engram)")
    p_dd.add_argument("--as-of", default=None,
                      help="fixed audit instant (timezone-aware ISO);"
                           " default: now")
    p_dd.add_argument("--audit-only", action="store_true",
                      help="read-only audit producing report.json/.md")
    p_dd.add_argument("--consolidate", action="store_true",
                      help="audit + full candidate + diff + receipt-backed"
                           " atomic publication + archive")
    p_dd.add_argument("--rearchive", default=None, metavar="RUN_ID",
                      help="补归档: rebuild the missing history archive"
                           " of a published/backup-failed run")
    p_dd.add_argument("--backend", default=None,
                      choices=["qwen3-gguf", "agent", "api"],
                      help="embedding backend for similarity candidates")
    p_dd.add_argument("--resume-run-id", default=None, metavar="RUN_ID",
                      help="continue an eligible interrupted DeepDream run")


def register_recovery(sub):
    p_recovery = sub.add_parser(
        "adjudication-recovery", aliases=["ai-recovery", "ai-adjudication-recovery"],
        help="preview/apply one failed Dream run's verified AI adjudications")
    p_recovery.add_argument("--ledger", default="ledger")
    p_recovery.add_argument("--derived-root", default=None)
    p_recovery.add_argument("--run-id", default=None,
                            help="historical Dream run id (defaults to the"
                                 " reviewed 2026-09-08 run)")
    p_recovery.add_argument("--apply", action="store_true",
                            help="write verified private artifacts/index;"
                                 " never publishes or edits the ledger")


def register_embed(sub):
    p_embed = sub.add_parser(
        "embed", help="build the vector index (<derived>/vectors/); the"
                      " agent backend exports embed-request.json instead")
    p_embed.add_argument("--ledger", default="ledger")
    p_embed.add_argument("--derived-root", default=None,
                         help="derived artifacts root (default:"
                              " <ledger-parent>/.cache/engram)")
    p_embed.add_argument("--backend", default=None,
                         choices=["qwen3-gguf", "agent", "api"],
                         help="embedding backend (default qwen3-gguf; the"
                              " skill wrapper forwards the local config's"
                              " embed_backend here)")

def run_replay(args, led, parser, ai_config=None):
    db = Path(args.db) if args.db else \
        paths_mod.db_path(led, args.derived_root)
    db.parent.mkdir(parents=True, exist_ok=True)
    conn, meta = replay_mod.replay(led, db_path=db)
    conn.close()
    for key, value in meta.items():
        print(f"{key}: {value}")


def run_render(args, led, parser, ai_config=None):
    conn, _ = replay_mod.replay(led)
    out = Path(args.out) if args.out else \
        paths_mod.views_dir(led, args.derived_root) / "Memory.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render_mod.render_memory(conn, args.budget), encoding="utf-8")
    conn.close()
    print(f"rendered {out}")


def run_memory(args, led, parser, ai_config=None):
    from ..consumer import memory_context, render_consumer

    token_budget = getattr(args, "budget_tokens", None)
    scopes = getattr(args, "scope", None)
    scope_prefixes = getattr(args, "scope_prefix", None)
    validity = getattr(args, "validity", "all")
    as_of = getattr(args, "as_of", None)
    output_format = getattr(args, "format", "markdown")
    if args.budget is not None or args.watchlist_samples is not None:
        if (token_budget is not None or scopes or scope_prefixes or validity != "all"
                or as_of is not None or output_format != "markdown"):
            parser.error("legacy --budget/--watchlist-samples cannot combine"
                         " with token/scope/time/JSON options")
        budget = DEFAULT_MEMORY_BUDGET if args.budget is None else args.budget
        budget = budget if budget > 0 else None
        samples = (DEFAULT_WATCHLIST_SAMPLES if args.watchlist_samples is None
                   else args.watchlist_samples)
        samples = samples if samples >= 0 else None
        print(render_consumer(led, args.derived_root, budget,
                              watchlist_samples=samples), end="")
        return
    try:
        packed = memory_context(
            led, args.derived_root,
            budget_tokens=DEFAULT_MEMORY_TOKENS if token_budget is None else token_budget,
            scopes=scopes, scope_prefixes=scope_prefixes, validity=validity, as_of=as_of,
            detail=getattr(args, "detail", "compact"))
    except ValueError as exc:
        parser.error(str(exc))
    if output_format == "json":
        import json

        from ..query.context import count_tokens

        payload = {k: v for k, v in packed.items() if k != "markdown"}
        envelope = payload["envelope"]
        envelope["serialized_json_tokens"] = 0
        while True:
            cost = count_tokens(json.dumps(
                payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n")
            if cost == envelope["serialized_json_tokens"]:
                break
            envelope["serialized_json_tokens"] = cost
        _print_json(payload, pretty=True)
    else:
        print(packed["markdown"])


def run_l2_check(args, led, parser, ai_config=None):
    from ..adjudication import validate_l2_response

    try:
        report = validate_l2_response(
            led, args.request, args.response, args.derived_root)
    except (OSError, TypeError, ValueError) as exc:
        _rejected("L2 response", exc)
    _print_json(report)


def run_verify(args, led, parser, ai_config=None):
    allow = _external_parents(args)
    rep = verify_mod.verify_ledger(led, external_parents=allow)
    print(f"events: {rep['events']}")
    if rep.get("uncommitted"):
        print(f"uncommitted batch members (ignored by replay):"
              f" {rep['uncommitted']}")
        for note in rep.get("uncommitted_notes", []):
            print(f"uncommitted: {note}")
    if rep["problems"]:
        for problem in rep["problems"]:
            print(f"problem: {problem}", file=sys.stderr)
        print(f"verify: {len(rep['problems'])} problem(s)")
        raise SystemExit(1)
    print("verify: OK (envelope checksums, parent DAG, payloads,"
          " materialized invariants, determinism)")


def run_dream(args, led, parser, ai_config=None):
    if args.check:
        from ..scheduling import check
        _print_json(check(led, args.derived_root, min_changes=args.min_changes), pretty=True)
        return
    try:
        from .. import dream as dream_mod
    except ImportError as exc:
        raise SystemExit(
            "dream needs the base install for the agent backend, or"
            " pip install -e \".[dream-local]\" for local Qwen") from exc
    resume_run_id = getattr(args, "resume_run_id", None)
    if resume_run_id:
        _resume_preflight_checked(led, getattr(args, "derived_root", None),
                                  resume_run_id, "dream", ai_config)
    dream_kwargs = {
        "backend": getattr(args, "backend", None),
        "derived": getattr(args, "derived_root", None),
        "ai_config": ai_config,
        "force_rejudge": getattr(args, "force_rejudge", False),
    }
    if resume_run_id:
        dream_kwargs["resume_run_id"] = resume_run_id
    rep = dream_mod.run(led, **dream_kwargs)
    print(f"rows: {rep['rows']} (merged groups: {rep['merged_groups']};"
          f" watchlist: {rep['watchlist']})")
    print(f"package: {rep['package']}")
    print(f"current: {rep['current']}")
    print(f"archive: {rep['archive']}  (本次 dream 的三层存档)")
    if rep["l2_request"]:
        print(f"l2 request: {rep['l2_request']}  (agent adjudicates at"
              " the CLI boundary, then re-runs dream)")
    print(f"memory:  {rep['memory']}  (hot view: {rep['hot']} rows)")
    print(f"ledger:  {rep['ledger_before']} lines before →"
          f" {rep['ledger_after']} after (source ledger writes 0;"
          f" delta {rep['ledger_after'] - rep['ledger_before']})")
    _print_run_stats(rep, ledger_dir=led,
                     derived_root=getattr(args, "derived_root", None))


def run_deepdream(args, led, parser, ai_config=None):
    from .. import deepdream as deepdream_mod
    from .. import dream_runtime as runtime_mod
    if args.rearchive:
        if getattr(args, "resume_run_id", None):
            raise SystemExit(
                "deepdream: --rearchive and --resume-run-id are mutually exclusive")
        droot = paths_mod.derived_root(led, args.derived_root)
        run_dir = runtime_mod.runs_dir(droot) / args.rearchive
        doc = runtime_mod.RunManifest(run_dir).load()
        pub = doc.get("publish") or {}
        pkg_path = Path(pub["package"])
        extras: dict[str, Path] = {}
        for name in ("report.json", "report.md", "diff.json"):
            candidate = run_dir / name
            if candidate.is_file():
                extras[name] = candidate
        sidecar = pkg_path.with_name(
            f"{pkg_path.stem}.deepdream.json")
        if sidecar.is_file():
            extras["candidate-sidecar.json"] = sidecar
        try:
            with runtime_mod.task_lock(droot):
                archive = runtime_mod.rearchive_run(
                    droot, args.rearchive,
                    pkg_path=pkg_path,
                    md_path=Path(pub["memory"]),
                    current_path=Path(pub["current"]),
                    l2_path=Path(pub["l2_request"])
                    if pub.get("l2_request") else None,
                    frozen_dir=run_dir / "frozen" / "ledger",
                    pkg=json.loads(pkg_path.read_text(encoding="utf-8")),
                    task_type=doc.get("task_type", "deepdream"),
                    extra_files=extras or None)
        except (OSError, ValueError, KeyError) as exc:
            _rejected("rearchive", exc)
        print(f"re-archived {args.rearchive} -> {archive}")
        return
    if bool(args.audit_only) == bool(args.consolidate):
        raise SystemExit(
            "deepdream: give exactly one of --audit-only |"
            " --consolidate")
    resume_run_id = getattr(args, "resume_run_id", None)
    if resume_run_id and args.audit_only:
        raise SystemExit(
            "deepdream resume rejected: audit-only runs have no"
            " publication to continue")
    if resume_run_id:
        _resume_preflight_checked(led, getattr(args, "derived_root", None),
                                  resume_run_id, "deepdream", ai_config)
        try:
            from engram_web.core.resume import validate_as_of
            validate_as_of(
                paths_mod.derived_root(led, getattr(args, "derived_root", None)),
                resume_run_id, getattr(args, "as_of", None))
        except (OSError, TypeError, ValueError) as exc:
            _rejected("deepdream resume", exc)
    try:
        if args.audit_only:
            rep = deepdream_mod.run_audit(
                led, derived=getattr(args, "derived_root", None),
                as_of=getattr(args, "as_of", None),
                backend=getattr(args, "backend", None))
        else:
            deepdream_kwargs = {
                "derived": getattr(args, "derived_root", None),
                "as_of": getattr(args, "as_of", None),
                "backend": getattr(args, "backend", None),
                "ai_config": ai_config,
            }
            if resume_run_id:
                deepdream_kwargs["resume_run_id"] = resume_run_id
            rep = deepdream_mod.run_consolidate(led, **deepdream_kwargs)
    except (OSError, ValueError) as exc:
        _rejected("deepdream", exc)
    sev = rep["by_severity"]
    print(f"run:     {rep['run_id']} (status {rep['status']})")
    print(f"findings: {rep['findings']}"
          f" (error {sev.get('error', 0)} · warning"
          f" {sev.get('warning', 0)} · info {sev.get('info', 0)})"
          + ("  [硬失败：账本验证未通过]" if rep["hard_failed"] else ""))
    if rep.get("diff"):
        print(f"diff:    {rep['diff']}  (member distance"
              f" {rep.get('members_distance')}, model changed:"
              f" {rep.get('model_changed')})")
    if rep.get("receipt_event"):
        print(f"receipt: {rep['receipt_event']}  (algorithmic"
              " acceptance saved in the run record)")
    if rep.get("archive"):
        print(f"archive: {rep['archive']}")
    print(f"digest:  {rep['summary_digest']}")
    print(f"report:  {rep['report']}")
    print(f"view:    {rep['report_md']}")
    _print_run_stats(rep, ledger_dir=led,
                     derived_root=getattr(args, "derived_root", None))


def run_recovery(args, led, parser, ai_config=None):
    from ..adjudication_recovery import HISTORICAL_RUN_ID, recover_historical_run
    try:
        report = recover_historical_run(
            led, args.run_id or HISTORICAL_RUN_ID,
            derived_root=args.derived_root, apply=args.apply)
    except (OSError, TypeError, ValueError) as exc:
        _rejected("adjudication recovery", exc)
    _print_json(report, pretty=True)


def run_embed(args, led, parser, ai_config=None):
    try:
        from .. import embed as embed_mod
    except ImportError as exc:
        raise SystemExit(
            "embed needs the base NumPy dependency:"
            " pip install -e .") from exc
    conn, _ = replay_mod.replay(led)
    nodes = semantic_input.recallable_nodes(conn)
    conn.close()
    idx = embed_mod.ensure_index(
        led, [n["id"] for n in nodes], [n["text"] for n in nodes],
        backend=args.backend, derived_override=args.derived_root)
    print(f"backend: {embed_mod.backend_name(args.backend)}"
          f" · model {idx['model']} · digest {idx['digest']}")
    print(f"index:   {len(idx['ids'])} texts -> {idx['npz_path']}")


def register_dream_ai_args(p_dream, p_dd):
    for target in (p_dream, p_dd):
        target.add_argument('--ai', action='store_true', help='AI semantic review with configured model')
        target.add_argument('--ai-config', default=None,
                            help='connection config file (default: ENGRAM_CONFIG_PATH or ~/.config/engram/config.json)')
        target.add_argument('--force-rejudge', action='store_true',
                            help='ignore reusable AI artifacts and re-run every group')


PARSERS = {
    "replay": register_replay,
    "render": register_render,
    "memory": register_memory,
    "l2-check": register_l2_check,
    "verify": register_verify,
    "dream": register_ream,
    "deepdream": register_deepdream,
    "recovery": register_recovery,
    "embed": register_embed,
}

RUNS = {
    "replay": run_replay,
    "render": run_render,
    "memory": run_memory,
    "l2-check": run_l2_check,
    "verify": run_verify,
    "dream": run_dream,
    "deepdream": run_deepdream,
    "recovery": run_recovery,
    "embed": run_embed,
}
