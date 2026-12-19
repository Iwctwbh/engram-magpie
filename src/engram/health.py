"""Read-only health facts; no repair, migration, model load or cache writes."""
from __future__ import annotations

import sqlite3
from pathlib import Path

from . import paths, verify
from .application.candidates import queue_entries
from .package import package_state, snapshot_from_meta
from .projection.checkpoint import checkpoint_path, load_checkpoint


def report(ledger_dir: str | Path, derived_root: str | Path | None = None, *,
           external_parents: frozenset[str] = frozenset()) -> dict:
    """Fully verify source events, then inspect current derived-state metadata.

    Verification includes two independent in-memory replays. Package freshness
    uses the verified projection over that same parsed event set, never a third
    replay or the disk SQLite cache. The package pointer, checkpoint and outbox
    remain best-effort live reads; no lock files are created.
    """
    ledger_dir = Path(ledger_dir)
    checks: dict[str, dict] = {}
    ledger_check = {
        "status": "error", "scope": "full ledger verification and double replay",
        "impact": "Source integrity or replayability has not been established.",
        "next_step": "Check the ledger path and listed errors before writing or rebuilding.",
    }
    checks["ledger"] = ledger_check
    checks["projection"] = {
        "status": "not_checked", "scope": "in-memory rebuild only",
        "impact": "Projection rebuild was skipped because source verification failed.",
        "next_step": "Resolve the reported ledger problem and rerun health.",
    }
    checks["package"] = {
        "status": "not_checked", "scope": "current pointer, package digest and member freshness",
        "impact": "Package freshness cannot be established without a valid source projection.",
        "next_step": "Resolve the reported ledger problem and rerun health.",
    }
    if not ledger_dir.is_dir():
        ledger_check["problems"] = ["Ledger directory does not exist or is not a directory."]
    else:
        try:
            with verify.verified_projection(ledger_dir, external_parents) as (result, conn, meta):
                ledger_check.update(result)
                if result["uncommitted"]:
                    ledger_check["uncommitted_note"] = (
                        "Uncommitted batch members remain on disk and are excluded from replay;"
                        " this report does not remove them.")
                if result["ok"]:
                    ledger_check.update(
                        status="ok", impact="Ledger checks and deterministic replay passed.",
                        next_step=None)
                    checks["projection"] = {
                        "status": "rebuildable", "scope": "verified in-memory snapshot",
                        "state_hash": meta["state_hash"],
                        "ledger_fingerprint": meta["ledger_fingerprint"],
                        "event_count": int(meta["event_count"]),
                        "impact": "The verified event set rebuilt deterministically in memory.",
                        "next_step": None,
                    }
                    try:
                        pkg, state, reason = package_state(
                            ledger_dir, derived_root, snapshot_from_meta(conn, meta))
                        checks["package"] = {
                            "status": state,
                            "scope": "current pointer and package checked against verified source snapshot",
                            "package_id": pkg.get("id") if pkg else None, "reason": reason,
                            "source_state_hash": meta["state_hash"],
                            "impact": ("Current baseline is usable with its hot view."
                                       if state == "fresh" else
                                       "Baseline is unavailable; ordinary memory uses its deterministic fallback."),
                            "next_step": (None if state == "fresh" else
                                          "Inspect the package reason; use the explicit Dream management path if rebuilding is needed."),
                        }
                    except (OSError, UnicodeError, ValueError, TypeError, KeyError, sqlite3.Error) as exc:
                        checks["package"].update(
                            status="corrupt", reason=str(exc),
                            impact="Package inspection failed; do not treat this baseline as current.",
                            next_step="Inspect the package failure; rebuild only through explicit management.")
        except (OSError, UnicodeError, ValueError, TypeError, sqlite3.Error) as exc:
            ledger_check.update(status="error", problems=[str(exc)])

    target = checkpoint_path(paths.db_path(ledger_dir, derived_root))
    checkpoint = {
        "scope": "checkpoint metadata readability and schema/projector version only",
        "path": str(target),
        "not_checked": ["recorded chunk prefixes", "cached SQLite contents", "incremental eligibility"],
    }
    try:
        if not target.exists():
            checkpoint.update(status="missing", impact="No checkpoint metadata is available.",
                              next_step="Full replay remains available; create a cache only if needed through replay.")
        elif load_checkpoint(paths.db_path(ledger_dir, derived_root)) is None:
            checkpoint.update(
                status="unreadable_or_incompatible",
                impact="Checkpoint metadata cannot be loaded at the current projection version.",
                next_step="Use a full replay to rebuild derived state when needed; source memory is separate.")
        else:
            checkpoint.update(
                status="readable", impact="Metadata loads; this does not prove the cached database is valid.",
                next_step=None)
    except OSError as exc:
        checkpoint.update(status="unreadable_or_incompatible", reason=str(exc),
                          impact="Checkpoint metadata could not be inspected.",
                          next_step="Check access to the derived root before rebuilding its cache.")
    checks["checkpoint"] = checkpoint

    outbox = {
        "scope": "stored pending/quarantined groups and unmigrated legacy entries",
        "delivery_reconciled": False,
        "note": "Stored states only; a pending group may already be committed after a crash. No migration or delivery was attempted.",
    }
    try:
        entries = queue_entries(ledger_dir, derived_root)
        counts = {state: sum(entry.get("state") == state for entry in entries)
                  for state in ("pending", "quarantined", "legacy_pending")}
        invalid = [entry for entry in entries
                   if entry.get("kind") in ("invalid-group", "invalid-legacy-row")]
        outbox.update(
            counts=counts, count_unit="candidate entries (malformed groups/rows count as one)",
            stored_group_count=len({entry["submission_id"] for entry in entries
                                    if entry.get("submission_id")}),
            invalid_entries=len(invalid),
            failures=[{key: entry.get(key) for key in
                       ("submission_id", "state", "kind", "last_error")}
                      for entry in entries if entry.get("last_error")][:20],
        )
        if counts["quarantined"] or invalid:
            outbox.update(status="quarantined",
                          impact="Some submissions require inspection before they can be delivered.",
                          next_step="Inspect candidate queue errors and correct the affected draft; do not blindly flush.")
        elif entries:
            outbox.update(status="pending",
                          impact="Stored submissions await delivery or reconciliation; saved state is not confirmed here.",
                          next_step="Inspect candidate queue and current relevance before explicitly flushing complete groups.")
        else:
            outbox.update(status="empty", impact="No pending or quarantined entries were found.",
                          next_step=None)
    except (OSError, UnicodeError, ValueError, TypeError, KeyError, sqlite3.Error) as exc:
        outbox.update(status="error", reason=str(exc),
                      impact="Pending submission state is unknown; do not assume the outbox is empty.",
                      next_step="Inspect outbox access/schema errors before any queue migration or delivery.")
    checks["outbox"] = outbox

    failures = [name for name, check in checks.items() if check["status"] == "error"]
    attention = [name for name, check in checks.items()
                 if check["status"] not in ("ok", "rebuildable", "fresh", "readable", "empty")]
    if ledger_check.get("uncommitted"):
        attention.append("ledger")
    return {
        "schema": "health/1", "read_only": True,
        "status": "error" if failures else "attention" if attention else "ok",
        "consistency": (
            "Source and package evaluation share one verified event set;"
            " package pointer, checkpoint and outbox are best-effort live reads."),
        "checks": checks, "failed_checks": failures,
        "attention_checks": sorted(set(attention)),
        "not_checked": ["cached SQLite contents", "vector/model availability",
                        "asset bodies", "backups", "remote replicas", "outbox delivery reconciliation"],
    }
