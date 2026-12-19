"""engram CLI: `PYTHONPATH=src python -m engram <cmd>` (or run via scripts/).

Subcommands:
  append      append one validated event (auto id/ts, parents default to
              the current ledger heads; use --root for a new root)
  tip         show the current ledger heads (candidate parents)
  update      supersede a memory and append its replacement (one batch)
  repair      physical ledger repair (the only sanctioned rewrite)
  purge       delete targets with tombstone receipts
  candidate   check editable drafts or commit deterministic candidate events
  asset       content-addressed file/image store (import/show/verify/
              export/orphans)
  recall      budgeted trigram FTS search, or single-ID detail via --id
  score       query-time q/i/a/u scoring with v2-parity gate (never stored)
  search      budgeted context search (compact summaries by default;
              full text only via --detail full --budget-tokens 0)
  loop        RSI receipt analysis and consolidation priority (read-only)
  replay      materialize the ledger into SQLite
  render      render the Memory.md projection
  memory      render the Memory-first agent consumer surface
  l2-check    validate an AI Agent adjudication response (writes nothing)
  verify      integrity + determinism checks
  dream       dream stage: candidates + gates, baseline package + Memory.md
  deepdream   full-ledger audit engine (audit-only / consolidate)
  adjudication-recovery  recover a historical AI adjudication run
  embed       build/refresh the vector index cache
  serve       start the server-web surface (optional extra: pip install
              engram-lattice[web]; the server is a peer client, everything
              below works without it)

The one-shot v2→v3 migration (migrate-v2 / migrate-v2-projects) has been
retired: the real ledger is migrated, and its historical event kinds
(migration_receipt, stream_register, project_link, ...) remain recognized
by replay/verify forever.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import asset_cmds, health_cmd, project_cmds, query_cmds, serve_cmd, write_cmds

_PARSER_ORDER = (
    (project_cmds, "replay"), (project_cmds, "render"),
    (project_cmds, "memory"), (project_cmds, "l2-check"),
    (project_cmds, "verify"),
    (health_cmd, "health"),
    (write_cmds, "repair"), (write_cmds, "purge"),
    (query_cmds, "recall"), (query_cmds, "score"),
    (write_cmds, "append"), (write_cmds, "candidate"), (write_cmds, "tip"),
    (query_cmds, "search"), (write_cmds, "update"),
    (asset_cmds, "asset"),
    (serve_cmd, "serve"),
    (project_cmds, "dream"), (project_cmds, "deepdream"),
    (project_cmds, "recovery"), (project_cmds, "embed"),
    (query_cmds, "loop"),
)

_RUNS = {}
for _mod in (write_cmds, query_cmds, project_cmds, asset_cmds, serve_cmd, health_cmd):
    _RUNS.update(_mod.RUNS)
_RUNS["ai-recovery"] = project_cmds.RUNS["recovery"]  # legacy alias

# Agent-facing consumer retrieval must remain usable when the memory/config
# root is read-only.  Caller identity still enters writer_context for evidence
# disclosure, but informational profile registration is a write and therefore
# belongs only to commands outside this pure consumer path.
_PURE_CONSUMER_COMMANDS = frozenset({"recall", "search", "memory", "health"})


def main(argv: list[str] | None = None) -> None:
    from ..provenance import writer_context
    token = writer_context.set(None)
    try:
        _main(argv)
    finally:
        writer_context.reset(token)


def _main(argv: list[str] | None = None) -> None:
    # JSONL and memory text are UTF-8. Windows may otherwise select a legacy
    # console codec (for example GBK), which cannot print arbitrary memories.
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(prog="engram",
                                     description="JSONL ledger -> SQLite -> Memory engine")
    sub = parser.add_subparsers(dest="cmd", required=True)

    for mod, name in _PARSER_ORDER:
        mod.PARSERS[name](sub)
    project_cmds.register_dream_ai_args(sub.choices["dream"],
                                        sub.choices["deepdream"])

    # every parser (root + subcommands) accepts the provenance overrides
    _argument_targets = []
    _seen_target_ids = set()
    for _target in (parser, *sub.choices.values()):
        if id(_target) in _seen_target_ids:
            continue
        _seen_target_ids.add(id(_target))
        _argument_targets.append(_target)
    for target in _argument_targets:
        target.add_argument("--agent", default=argparse.SUPPRESS,
                            help="actual calling agent for this invocation only")
        target.add_argument("--model", default=argparse.SUPPRESS,
                            help="host-reported calling model for this invocation")
        target.add_argument("--reasoning-effort", default=argparse.SUPPRESS,
                            choices=("none", "minimal", "low", "medium", "high",
                                     "xhigh", "max", "ultra"),
                            help="host-reported reasoning effort; use none if absent")
    args = parser.parse_args(argv)
    from ..provenance import (
        config_path,
        from_config,
        register_writer_profile,
        validate_writer_identity,
        writer_context,
    )
    agent = getattr(args, "agent", None)
    model = getattr(args, "model", None)
    reasoning_effort = getattr(args, "reasoning_effort", None)
    try:
        config = config_path()
        agent, model, reasoning_effort = validate_writer_identity(
            agent, model, reasoning_effort)
    except ValueError as exc:
        parser.error(str(exc))
    ai_config = None
    if getattr(args, 'ai', False):
        from ..ai_dream import from_file
        try:
            ai_config = from_file(args.ai_config)
        except ValueError as exc:
            parser.error(str(exc))
    # serve's --ledger defaults to None (resolved later by engram_web);
    # every other subcommand names a concrete default
    led = Path(getattr(args, "ledger", None) or "ledger")
    candidate_check = args.cmd == "candidate" and args.action == "check"
    if args.cmd not in _PURE_CONSUMER_COMMANDS and not candidate_check:
        config = register_writer_profile(
            config, agent=agent, model=model,
            reasoning_effort=reasoning_effort, ledger_dir=led)
    writer_context.set(from_config(
        config, agent=agent, model=model,
        reasoning_effort=reasoning_effort))

    _RUNS[args.cmd](args, led, parser, ai_config)
