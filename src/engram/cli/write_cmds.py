"""Ledger-writing commands: append / tip / update / repair / purge / candidate."""


from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path

from .. import ledger as ledger_mod
from .. import replay as replay_mod
from .. import verify as verify_mod
from ..domain.events import KNOWN_EVENT_KINDS, make_event_id
from ..query import retrieval as retrieval_mod
from .common import _external_parents, _print_json, _rejected, ledger_heads


def register_repair(sub):
    p_repair = sub.add_parser(
        "repair", help="truncate an uncommitted crash fragment from the"
                       " last chunk (the only sanctioned physical write,"
                       " review section 3.2)")
    p_repair.add_argument("--ledger", default="ledger")
    p_repair.add_argument("--apply", action="store_true",
                          help="actually truncate (default: dry-run report)")


def register_purge(sub):
    p_purge = sub.add_parser(
        "purge", help="physically erase events referencing target ids"
                      " (user-authorized manual exception, review"
                      " section 3.2 / ADR 0012)")
    p_purge.add_argument("--ledger", default="ledger")
    p_purge.add_argument("--derived-root", default=None)
    p_purge.add_argument("--target", action="append", default=[],
                         help="memory/evidence id to erase (repeatable)")
    p_purge.add_argument("--apply", action="store_true",
                         help="actually rewrite chunks + wipe derived"
                              " caches + append the audit receipt"
                              " (default: dry-run report)")
    p_purge.add_argument("--purge-assets", action="store_true",
                         help="with --apply: also erase the local object"
                              " bytes of every affected asset digest and"
                              " delete replicas on the providers named by"
                              " --asset-remote (report-only otherwise)")
    p_purge.add_argument("--asset-remote", action="append", default=[],
                         help="filesystem asset provider root to purge"
                              " replicas from (repeatable)")
    p_purge.add_argument("--actor", default="operator")


def register_append(sub):
    p_append = sub.add_parser("append", help="append one validated event")
    p_append.add_argument("--ledger", default="ledger")
    p_append.add_argument("--kind", required=True)
    p_append.add_argument("--payload-json", default=None,
                          help="inline JSON payload object")
    p_append.add_argument("--payload-file", default=None,
                          help="UTF-8 file containing the JSON payload object")
    p_append.add_argument("--id", default=None,
                          help="explicit event id (default: <prefix>-<random>)")
    p_append.add_argument("--parents", default=None,
                          help="comma-separated parent ids (default: current heads)")
    p_append.add_argument("--root", action="store_true",
                          help="append with no parents (new root)")
    p_append.add_argument("--actor", default="agent")
    p_append.add_argument("--ts", default=None,
                          help="explicit event timestamp (ISO UTC); default: now")
    p_append.add_argument("--external-parent", action="append", default=[],
                          help="allowlist a pre-migration parent id this"
                               " event may reference (repeatable /"
                               " comma-separated); new dangling parents"
                               " are refused by default")
    p_append.add_argument("--atomic-batch", action="store_true",
                          help="close the batch with a batch_commit marker"
                               " (review 4.3 方案 B): a crash mid-write"
                               " leaves the lines invisible to replay"
                               " instead of a half-applied unit")


def register_candidate(sub):
    p_cand = sub.add_parser(
        "candidate", help="AI/caller candidate path: stable idempotency"
                          " key + write budget (review §4.1/§7.4)")
    p_cand.add_argument("--ledger", default="ledger")
    p_cand.add_argument("--derived-root", default=None)
    p_cand.add_argument("action", choices=["check", "submit", "queue", "flush"],
                        help="check or submit a draft / list or drain queue")
    p_cand.add_argument("--payload-file", default=None,
                        help="UTF-8 JSON: one candidate object or an array"
                             " of {kind, payload, idempotency_key?}")
    p_cand.add_argument("--actor", default="ai")
    p_cand.add_argument("--key", default=None,
                        help="explicit idempotency key (default:"
                             " content-derived)")
    p_cand.add_argument("--per-minute", type=int, default=30,
                        help="write budget: events per actor per minute")
    p_cand.add_argument("--session", default=None,
                        help="session id for the per-session budget cap")
    p_cand.add_argument("--per-session", type=int, default=None)
    p_cand.add_argument("--limit", type=int, default=None,
                        help="flush: drain at most N queued candidates")


def register_tip(sub):
    p_tip = sub.add_parser("tip", help="show current ledger heads")
    p_tip.add_argument("--ledger", default="ledger")


def register_update(sub):
    p_update = sub.add_parser(
        "update", help="supersede + replacement upsert in one batch")
    p_update.add_argument("--ledger", default="ledger")
    p_update.add_argument("--reason", default="updated via CLI")
    p_update.add_argument("--type", default="fact",
                          help="replacement memory type (default: fact)")
    p_update.add_argument("--confidence", type=float, default=None)
    p_update.add_argument("--importance", type=float, default=None)
    p_update.add_argument("target", help="memory_id to supersede")
    p_update.add_argument("text", help="replacement text")


def run_repair(args, led, parser, ai_config=None):
    found = ledger_mod.find_uncommitted_tail(led)
    if found is None:
        print("repair: nothing to do (every line ends with a newline)")
    else:
        path, committed = found
        size = path.stat().st_size
        print(f"repair: {path.name} ends in an uncommitted fragment"
              f" ({size - committed} bytes after the last newline)")
        if not args.apply:
            print("repair: dry run — re-run with --apply to truncate;"
                  " verify stays the auditor of record")
            raise SystemExit(1)
        report = ledger_mod.repair_uncommitted_tail(led)
        if not report["fragment"]:
            # another writer repaired between the dry check and the
            # locked truncate — harmless, say so instead of KeyError
            print("repair: nothing to do (already repaired)")
        else:
            print(f"repair: truncated {report['dropped_bytes']} bytes"
                  f" (committed prefix {report['committed_bytes']}) —"
                  " run `engram verify` next")


def run_purge(args, led, parser, ai_config=None):
    from ..application import purge as purge_mod

    providers = ()
    if args.asset_remote:
        from ..application.asset_sync import FilesystemProvider

        providers = tuple(FilesystemProvider(root)
                          for root in args.asset_remote)
    try:
        if args.apply:
            report = purge_mod.apply_purge(
                led, args.target, actor=args.actor,
                purge_assets=args.purge_assets, providers=providers)
        else:
            report = purge_mod.plan_purge(led, args.target)
    except (OSError, ValueError) as exc:
        _rejected("purge", exc)
    if not args.apply:
        print(f"purge dry-run: {report['events']} event(s) reference"
              f" {len(report['targets'])} target(s) across"
              f" {len(report['chunks'])} chunk(s)")
        for kind, count in sorted(report["kinds"].items()):
            print(f"  {kind}: {count}")
        pending = report.get("outbox_purge_plan", {})
        if pending.get("matched"):
            print(f"  outbox: {len(pending['matched'])} whole pending/quarantined"
                  " submission(s) would be cancelled and their bodies erased")
            print("  re-run with --apply to cancel these outbox submissions")
        if pending.get("uncovered"):
            print("  WARNING — unclassifiable outbox quarantine is not covered:")
            for submission_id in pending["uncovered"]:
                print(f"    {submission_id}")
        if report.get("asset_digests"):
            print(f"  asset digests: {len(report['asset_digests'])}"
                  " (local objects: "
                  f"{len(report['asset_objects'])})")
            for entry in report["asset_objects"]:
                print(f"    {entry['digest']}"
                      f" ({entry['byte_size']} bytes)")
        print("  WARNING — copies this command cannot erase:")
        for note in report.get("uncontrollable_copies", []):
            print(f"    {note}")
        if report["events"]:
            print(f"  survivors parenting erased lines:"
                  f" {report['survivors_parenting_targets']}"
                  " (covered by the purge_receipt tombstone)")
            extra = (" + erase asset objects"
                     if args.purge_assets else "")
            print("  re-run with --apply" + extra + " to rewrite chunks,"
                  " wipe the derived root, and append the audit receipt")
    else:
        if not report.get("applied"):
            print(f"purge: nothing to do ({report.get('reason')})")
        else:
            if report.get("receipt"):
                print(f"purge: erased {report['erased']} event(s),"
                      f" receipt {report['receipt']}, derived root wiped")
            else:
                print(f"purge: {report.get('reason', 'outbox changes applied')}")
            surface = report.get("asset_purge_report")
            if surface:
                print(f"purge: erased {len(surface['local_objects_deleted'])}"
                      " local asset object(s)")
                refused = [r for r in surface["providers"]
                           if not r.get("deleted")]
                print(f"purge: provider replicas: "
                      f"{len(surface['providers']) - len(refused)} deleted,"
                      f" {len(refused)} refused/failed")
                for item in refused:
                    print(f"  refused {item['digest']} on"
                          f" {item['provider']}: {item.get('error')}")
            print("purge: WARNING — git history and every remote or"
                  " backup still contain the erased bytes; disposing"
                  " of them is your git operation (history rewrite /"
                  " backup destruction)")
        pending = report.get("outbox_purge_report", {})
        if pending.get("cancelled"):
            print(f"purge: cancelled {len(pending['cancelled'])} whole outbox submission(s)")
        if pending.get("uncovered"):
            print("purge: WARNING — outbox quarantine content NOT erased; inspect:")
            for submission_id in pending["uncovered"]:
                print(f"  {submission_id}")
    rep = verify_mod.verify_ledger(led)
    if rep["problems"]:
        for problem in rep["problems"]:
            print(f"problem: {problem}", file=sys.stderr)
        raise SystemExit(1)


def run_append(args, led, parser, ai_config=None):
    if args.kind not in KNOWN_EVENT_KINDS:
        parser.error(f"unknown event kind {args.kind!r}")
    if bool(args.payload_json) == bool(args.payload_file):
        parser.error("give exactly one of --payload-json / --payload-file")
    if args.payload_file:
        payload = json.loads(Path(args.payload_file)
                             .read_text(encoding="utf-8"))
    else:
        payload = json.loads(args.payload_json)
    if not isinstance(payload, dict):
        parser.error("payload must be a JSON object")
    if args.parents and args.root:
        parser.error("--parents and --root are mutually exclusive")
    if args.parents:
        parents = [p.strip() for p in args.parents.split(",") if p.strip()]
    elif args.root:
        parents = []
    else:
        # None: resolved to the CURRENT heads inside the append lock
        # (PLAN P0-A) — no compute-then-write race
        parents = None
    event = {
        "id": args.id or make_event_id(args.kind),
        "parents": parents,
        "kind": args.kind,
        "ts": args.ts or ledger_mod.utc_now_iso(),
        "actor": args.actor,
        "payload": payload,
    }
    try:
        ext = _external_parents(args)
        ledger_mod.append_events(led, [event], external_parents=ext,
                                 atomic_batch=args.atomic_batch)
    except (ValueError, TypeError) as exc:
        # locate the failure before anything looks like success
        _rejected("append", exc)
    print(f"appended {event['id']} kind={event['kind']}"
          f" parents={event['parents'] or ['<root>']}"
          + (" [atomic batch]" if args.atomic_batch else ""))


def run_candidate(args, led, parser, ai_config=None):
    from ..application import candidates as cand_mod

    try:
        budget = cand_mod.WriteBudget(
            per_minute=args.per_minute, session=args.session,
            per_session=args.per_session)
    except (TypeError, ValueError) as exc:
        _rejected("candidate", exc)
    if args.action == "queue":
        entries = cand_mod.queue_entries(led, args.derived_root)
        pending = sum(e.get("state") in ("pending", "legacy_pending") for e in entries)
        quarantined = sum(e.get("state") == "quarantined" for e in entries)
        legacy = sum(e.get("state") == "legacy_pending" for e in entries)
        print(f"queued candidates: {pending} (local pending; not yet ledger facts)")
        print(f"quarantined entries: {quarantined}; legacy entries awaiting migration: {legacy}")
        for e in entries:
            print(f"- {e.get('event_id')} kind={e.get('kind')}"
                  f" actor={e.get('actor')}"
                  f" state={e.get('state')} submission={e.get('submission_id', 'legacy')}"
                  f" queued_at={e.get('queued_at', '?')}")
            if e.get("last_error"):
                print(f"  {e['last_error']}")
    elif args.action == "flush":
        report = cand_mod.flush(led, actor=args.actor, budget=budget,
                                derived_root=args.derived_root,
                                limit=args.limit)
        _print_json(report)
    else:
        if not args.payload_file:
            parser.error(f"candidate {args.action} needs --payload-file")
        doc = json.loads(Path(args.payload_file)
                         .read_text(encoding="utf-8"))
        batch = doc if isinstance(doc, list) else [doc]
        if args.key is not None and len(batch) == 1:
            batch = [{**batch[0], "idempotency_key": args.key}]
        elif args.key is not None:
            parser.error("--key applies to a single candidate object")
        try:
            if args.action == "check":
                from ..application.candidate_impact import preview
                from ..provenance import writer_context

                intents = [cand_mod.validate_candidate(item) for item in batch]
                impact = preview(led, batch, actor=args.actor)
                _print_json({
                    "valid": True,
                    "committed": False,
                    "writer": dict(writer_context.get() or {}),
                    "candidates": [
                        {"kind": item["kind"], "event_id": item["event_id"]}
                        for item in intents
                    ],
                    "impact": impact,
                })
            else:
                report = cand_mod.submit(led, batch, actor=args.actor,
                                         budget=budget,
                                         derived_root=args.derived_root)
                _print_json(report)
        except cand_mod.CandidateRejected as exc:
            _print_json(exc.report)
            raise SystemExit(1) from exc
        except (ValueError, TypeError) as exc:
            _rejected("candidate", exc)


def run_tip(args, led, parser, ai_config=None):
    heads = ledger_heads(led)
    if not heads:
        print("(empty ledger)")
    else:
        for h in heads:
            print(h)


def run_update(args, led, parser, ai_config=None):
    row = None
    conn, _ = replay_mod.replay(led)
    row = retrieval_mod.recallable_node(conn, args.target)
    conn.close()
    if row is None:
        parser.error(f"no recallable memory {args.target!r} to update")
    scope, semantic_key = row
    now = ledger_mod.utc_now_iso()
    new_id = f"{args.target.rsplit('-', 1)[0]}-{uuid.uuid4().hex[:6]}"
    payload = {"memory_id": new_id, "type": args.type,
               "text": args.text, "scope": scope, "level": "normal",
               "recorded_at": now, "supersedes": args.target}
    if args.confidence is not None:
        payload["confidence"] = args.confidence
    if args.importance is not None:
        payload["importance"] = args.importance
    if args.type in ("rule", "preference", "procedure"):
        if not semantic_key:
            parser.error(f"{args.type} requires the old memory to carry"
                         " a semantic_key")
        payload["semantic_key"] = semantic_key
    # ordered batch (PLAN P0-A): replacement FIRST, then the
    # supersedes lineage edge, retire old LAST — an interrupted batch
    # leaves "old + new coexisting, visible as disputed", never a
    # retired node with no successor. Parents chain event-to-event so
    # the batch is one lineage, not three parentless roots.
    e1 = make_event_id("memory_upsert")
    e2 = make_event_id("edge_upsert")
    e3 = make_event_id("supersede")
    batch = [
        {"id": e1, "parents": None,   # current heads, inside the lock
         "kind": "memory_upsert", "ts": now, "actor": "cli",
         "payload": payload},
        {"id": e2, "parents": [e1],
         "kind": "edge_upsert", "ts": now, "actor": "cli",
         "payload": {"src": new_id, "dst": args.target,
                     "relation": "supersedes",
                     "note": args.reason}},
        {"id": e3, "parents": [e2],
         "kind": "supersede", "ts": now, "actor": "cli",
         "payload": {"target": args.target, "reason": args.reason}},
    ]
    try:
        # update is THE atomic-batch case (§4.3): a crash between
        # supersede and replacement must never leave a superseded
        # memory with no successor visible to replay
        ledger_mod.append_events(led, batch, atomic_batch=True)
    except (ValueError, TypeError) as exc:
        _rejected("update", exc)
    print(f"superseded {args.target} -> created {new_id}"
          f" ({len(batch)} events [atomic batch], lineage edge {new_id}"
          f" -supersedes-> {args.target})")


PARSERS = {
    "repair": register_repair,
    "purge": register_purge,
    "append": register_append,
    "candidate": register_candidate,
    "tip": register_tip,
    "update": register_update,
}

RUNS = {
    "repair": run_repair,
    "purge": run_purge,
    "append": run_append,
    "candidate": run_candidate,
    "tip": run_tip,
    "update": run_update,
}
