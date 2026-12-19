"""Asset commands: import / show / verify / export / orphans.

``engram asset import <path>`` copies a file into the content-addressed
object store beside the ledger and registers it in ONE atomic ledger
batch (optionally with a memory + attach). The object always lands
before the ledger references it; a crash in between leaves an orphan
that ``engram asset orphans`` reports but never deletes.
"""

from __future__ import annotations

import argparse
import sys

from .common import _print_json, _rejected

# every asset action takes the same location flags; argparse
# subparsers do not inherit the parent's options, so share this parent
_ASSET_PARENT = argparse.ArgumentParser(add_help=False)
_ASSET_PARENT.add_argument("--ledger", default="ledger")
_ASSET_PARENT.add_argument("--derived-root", default=None)


def register_asset(sub):
    p_asset = sub.add_parser(
        "asset", help="content-addressed file/image asset store"
                      " (import/show/verify/export/orphans)")
    actions = p_asset.add_subparsers(dest="asset_action", required=True)

    p_imp = actions.add_parser(
        "import", help="copy a file into the object store and register it"
                       " (object first, ledger second)",
        parents=[_ASSET_PARENT])
    p_imp.add_argument("path", help="file to import")
    p_imp.add_argument("--caption", default=None,
                       help="bounded sanitized description")
    p_imp.add_argument("--meaning", default=None,
                       help="bounded semantic note")
    p_imp.add_argument("--sensitivity", default=None,
                       choices=("public", "internal", "private", "restricted"))
    p_imp.add_argument("--retention", default=None,
                       choices=("keep", "review"))
    p_imp.add_argument("--source-name", default=None,
                       help="sanitized display basename; by default NO"
                            " filename enters the ledger (privacy default)")
    p_imp.add_argument("--memory-text", default=None,
                       help="also append a memory + asset_attach in the"
                            " same atomic batch")
    p_imp.add_argument("--memory-type", default="fact")
    p_imp.add_argument("--role", default="evidence",
                       choices=("evidence", "illustration", "source", "output"))
    p_imp.add_argument("--override-size", action="store_true",
                       help="allow up to the 2 GB override ceiling"
                            " (default cap: 100 MB)")
    p_imp.add_argument("--max-copy-bytes", type=int, default=None,
                       help="policy override: per-file copy cap in bytes")
    p_imp.add_argument("--total-quota-bytes", type=int, default=None,
                       help="policy override: total originals quota")

    p_show = actions.add_parser(
        "show", help="asset metadata, links, availability",
        parents=[_ASSET_PARENT])
    p_show.add_argument("digest", help="sha256:<64 hex> (or bare <64 hex>)")

    p_ver = actions.add_parser(
        "verify", help="check objects against registrations",
        parents=[_ASSET_PARENT])
    p_ver.add_argument("digest", nargs="?", default=None,
                       help="limit to one digest (default: all)")
    p_ver.add_argument("--full", action="store_true",
                       help="re-hash object bytes (slow path); default is"
                            " metadata-only")

    p_exp = actions.add_parser("export", help="export an object explicitly",
                               parents=[_ASSET_PARENT])
    p_exp.add_argument("digest")
    p_exp.add_argument("--output", required=True)
    p_exp.add_argument("--include-restricted", action="store_true",
                       help="required for restricted assets (r3 contract)")

    actions.add_parser("orphans", help="report GC candidates"
                                       " (never deletes anything)",
                       parents=[_ASSET_PARENT])

    p_sync = actions.add_parser(
        "sync-status", help="object-first sync state vs a remote"
                            " provider directory",
        parents=[_ASSET_PARENT])
    p_sync.add_argument("--remote", required=True,
                        help="filesystem provider root (e.g. an"
                             " encrypted sync folder)")

    p_push = actions.add_parser(
        "push", help="upload registered local objects to the remote"
                     " (object-first: run BEFORE git push of ledger"
                     " chunks)",
        parents=[_ASSET_PARENT])
    p_push.add_argument("--remote", required=True)
    p_push.add_argument("--digest", action="append", default=[],
                        help="limit to specific digests (repeatable)")

    p_fetch = actions.add_parser(
        "fetch", help="materialize remote-only objects locally"
                      " (digest re-verified on every transfer)",
        parents=[_ASSET_PARENT])
    p_fetch.add_argument("--remote", required=True)
    p_fetch.add_argument("--digest", action="append", default=[])


def _policy_from(args):
    from ..application.assets import AssetPolicy

    policy = AssetPolicy()
    if args.max_copy_bytes is not None:
        policy.max_copy_bytes = args.max_copy_bytes
    if args.total_quota_bytes is not None:
        policy.total_quota_bytes = args.total_quota_bytes
    return policy


def _norm_digest(raw: str) -> str:
    from ..paths import normalize_asset_digest

    return normalize_asset_digest(raw)


def run_asset(args, led, parser, ai_config=None):
    from ..application import assets as assets_mod

    action = args.asset_action
    if action == "import":
        try:
            report = assets_mod.import_file(
                led, args.path, policy=_policy_from(args),
                sensitivity=args.sensitivity, retention=args.retention,
                caption=args.caption, meaning=args.meaning,
                source_name=args.source_name,
                memory_text=args.memory_text, memory_type=args.memory_type,
                role=args.role, override_size=args.override_size)
        except (OSError, ValueError) as exc:
            _rejected("asset import", exc)
        print(f"imported {report.digest} ({report.media_type},"
              f" {report.byte_size} bytes)")
        print(f"  object: {report.object_path}")
        if report.deduplicated:
            print("  object deduplicated (bytes already present)")
        if not report.registered:
            print("  already registered — no second register event")
        for eid in report.event_ids:
            print(f"  event: {eid}")
    elif action == "show":
        _print_json(assets_mod.show_asset(led, _norm_digest(args.digest)),
                    pretty=True)
    elif action == "verify":
        report = assets_mod.verify_assets(
            led, digest=_norm_digest(args.digest)
            if args.digest else None, full=args.full)
        for entry in report["results"]:
            print(f"{entry['status']:<16} {entry['digest']}")
        print(f"asset verify: {report['checked']} checked,"
              f" {'ok' if report['ok'] else 'PROBLEMS FOUND'}")
        if not report["ok"]:
            raise SystemExit(1)
    elif action == "export":
        try:
            report = assets_mod.export_asset(
                led, _norm_digest(args.digest), args.output,
                include_restricted=args.include_restricted)
        except (OSError, ValueError) as exc:
            _rejected("asset export", exc)
        print(f"exported {report['digest']} -> {report['output']}"
              f" ({report['byte_size']} bytes, digest re-verified)")
    elif action == "orphans":
        report = assets_mod.orphans_report(led)
        for entry in report["unreferenced_objects"]:
            print(f"unreferenced {entry['digest']}"
                  f" ({entry['byte_size']} bytes)")
        for path in report["stale_quarantine"]:
            print(f"stale quarantine {path}")
        total = sum(e["byte_size"]
                    for e in report["unreferenced_objects"])
        print(f"orphans: {len(report['unreferenced_objects'])} unreferenced"
              f" object(s), {total} bytes; {len(report['stale_quarantine'])}"
              " stale quarantine file(s) — candidates only, nothing deleted")
        if report["unreferenced_objects"] or report["stale_quarantine"]:
            print("orphans: removal requires an explicit operator action"
                  " (concurrent syncs may still reference these)",
                  file=sys.stderr)
    elif action == "sync-status":
        from ..application.asset_sync import FilesystemProvider, sync_status

        provider = FilesystemProvider(args.remote)
        _print_json(sync_status(led, provider), pretty=True)
    elif action == "push":
        from ..application.asset_sync import FilesystemProvider, push_objects

        report = push_objects(led, FilesystemProvider(args.remote),
                              digests=args.digest or None)
        for digest in report["pushed"]:
            print(f"pushed {digest}")
        for digest in report["skipped_existing"]:
            print(f"skipped {digest} (already on remote)")
        for item in report["failed"]:
            print(f"FAILED {item['digest']}: {item['error']}",
                  file=sys.stderr)
        print(f"push: {len(report['pushed'])} uploaded,"
              f" {len(report['skipped_existing'])} skipped,"
              f" {len(report['failed'])} failed")
        if report["failed"]:
            raise SystemExit(1)
    elif action == "fetch":
        from ..application.asset_sync import FilesystemProvider, fetch_missing

        report = fetch_missing(led, FilesystemProvider(args.remote),
                               digests=args.digest or None)
        for digest in report["fetched"]:
            print(f"fetched {digest}")
        for item in report["failed"]:
            print(f"FAILED {item['digest']}: {item['error']}",
                  file=sys.stderr)
        print(f"fetch: {len(report['fetched'])} fetched,"
              f" {len(report['failed'])} failed")
        if report["failed"]:
            raise SystemExit(1)
    else:  # pragma: no cover - argparse enforces the choices
        parser.error(f"unknown asset action {action!r}")


PARSERS = {"asset": register_asset}
RUNS = {"asset": run_asset}
