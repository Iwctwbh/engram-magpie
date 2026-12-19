"""DeepDream publish & recovery: receipts, pointer flip, pending-publish
completion, crash recovery."""
from __future__ import annotations

import json
from pathlib import Path

from ..domain.codec import content_sha256
from . import runtime
from .publish import write_view_and_flip
from .render import render_memory_md

# -------------------------------------------------------------- receipts

def _receipt_event(run_id: str, pkg: dict, gates: dict,
                   audit_summary: dict) -> dict:
    """Build the deterministic payload for a publish run record.

    The event-shaped return value is retained for legacy recovery and
    callers that display the receipt id.  New DeepDream runs persist this
    object below ``<derived>/runs/<run_id>`` and never append it to the
    source ledger.
    """
    payload = {
        "run_id": run_id,
        "package": pkg["id"],
        "content_digest": pkg["content_digest"],
        "algorithm_version": pkg["algorithm_version"],
        "embedding_digest": (pkg.get("embedding") or {}).get("model_digest"),
        "mode": "deepdream-consolidate",
        "gates": gates,
        "audit": audit_summary,
    }
    digest = content_sha256(payload)[7:23]
    return {"id": f"pub-{digest}", "parents": None,
            "kind": "publish_receipt", "ts": None, "actor": "deepdream",
            "payload": payload}



def _receipt_in_ledger(ledger_dir: Path, receipt_id: str) -> dict | None:
    from ..ledger import scan_events
    for ev in scan_events(Path(ledger_dir)):
        if ev.get("id") == receipt_id:
            return ev
    return None


def _receipt_for_run(ledger_dir: Path, droot: Path, run_id: str,
                     doc: dict | None = None) -> dict | None:
    """Load a run receipt, falling back to the pre-boundary ledger event.

    The fallback is deliberately restricted to the receipt id recorded by
    that run's manifest.  A receipt from another run can never become the
    target of this recovery operation merely because it names the same
    package.
    """
    run_dir = runtime.runs_dir(droot) / run_id
    local = runtime.load_publish_receipt(run_dir)
    if local is not None:
        return {**local, "run_id": run_id, "source": "run-record"}
    doc = doc if isinstance(doc, dict) else runtime.RunManifest(run_dir).load()
    receipt_id = (doc.get("legacy_publish_receipt_event")
                  or doc.get("publish_receipt_event"))
    if not isinstance(receipt_id, str) or not receipt_id:
        return None
    legacy = _receipt_in_ledger(ledger_dir, receipt_id)
    if legacy is None:
        return None
    return {**legacy, "receipt_id": receipt_id, "run_id": run_id,
            "source": "legacy-ledger"}


def _package_id(value) -> str | None:
    if not isinstance(value, str) or not value:
        return None
    return value.removesuffix(".json")


def _publish_failure(manifest: runtime.RunManifest, *, error: str,
                     status: str = runtime.STATUS_FAILED) -> str:
    manifest.set_status(status, ended_at=runtime.now_iso(),
                        failure={"stage": "publish", "error": error})
    return "outdated" if status == runtime.STATUS_OUTDATED \
        else "not-published"


# ---------------------------------------------------- publish & recovery

def _verify_package_file(pkg_dir: Path, pkg: dict) -> Path | None:
    """The published package file must exist and digest-verify, or
    idempotent completion must refuse to guess."""
    path = pkg_dir / f"{pkg['id']}.json"
    if not path.is_file():
        return None
    try:
        on_disk = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    body = {k: v for k, v in on_disk.items()
            if k not in ("id", "content_digest")}
    digest = content_sha256(body)
    if digest != pkg.get("content_digest"):
        return None
    return path


def _flip_pointer(droot: Path, pkg: dict, memory_md: str,
                  l2: dict | None, provenance: dict | None = None) -> dict:
    """Write the view, the L2 request, and flip current.json LAST."""
    pointer = {"schema_version": 2,
               "package": f"{pkg['id']}.json",
               "content_digest": pkg["content_digest"],
               "algorithm_version": pkg.get("algorithm_version")}
    # Schema 3 keeps operational ledger watermarks in provenance rather than
    # the semantic package body.  Preserve any available fence fields in the
    # pointer for recovery, while keeping this writer compatible with both
    # legacy and schema-3 packages.
    for key in ("semantic_input_digest", "ledger_fingerprint",
                "event_count", "projection_state_hash"):
        if pkg.get(key) is not None:
            pointer[key] = pkg[key]
    if provenance:
        pointer["provenance"] = dict(provenance)
        pointer.update({key: value for key, value in provenance.items()
                        if key in ("ledger_fingerprint", "state_hash",
                                   "event_count", "ledger_lines",
                                   "input_digest",
                                   "semantic_input_event_ids")})
        if "state_hash" in provenance:
            pointer["projection_state_hash"] = provenance["state_hash"]
    return write_view_and_flip(droot, pkg["id"], memory_md, l2, pointer)


def complete_pending_publish(ledger_dir: Path, droot: Path,
                             run_id: str) -> str:
    """Idempotently finish a publish interrupted before the pointer flip.

    New runs use an immutable local receipt plus a fenced
    ``PUBLISH_INTENT.json``.  A legacy ``publish_receipt_event`` in the
    source ledger is still accepted for migration.  Recovery refuses to
    overwrite a valid newer pointer, and refuses to guess when
    ``current.json`` is present but corrupt.

    Returns ``completed``, ``already``, ``outdated`` or ``not-published``.
    Caller must hold the task lock.
    """
    run_dir = runtime.runs_dir(droot) / run_id
    manifest = runtime.RunManifest(run_dir)
    doc = manifest.load()
    if not doc:
        return "not-published"
    receipt = _receipt_for_run(ledger_dir, droot, run_id, doc)
    if receipt is None:
        return "not-published"
    payload = receipt.get("payload") or {}
    pkg_id = _package_id(payload.get("package"))
    content_digest = payload.get("content_digest")
    if not pkg_id or not isinstance(content_digest, str) or not content_digest:
        return _publish_failure(
            manifest, error="publish receipt has an invalid package target")
    pkg_stub = {"id": pkg_id, "content_digest": content_digest}
    pkg_path = _verify_package_file(Path(droot) / "packages", pkg_stub)
    if pkg_path is None:
        return _publish_failure(
            manifest,
            error="publish receipt exists but its package is missing or"
                  " fails digest verification; nothing was published")
    pkg = json.loads(pkg_path.read_text(encoding="utf-8"))
    mark = runtime.committed(run_dir)
    pointer_state, current = runtime.current_pointer_state(droot)
    if mark is not None:
        # A committed run may already have been superseded by a newer
        # package.  Its own publication is still complete; never rewrite
        # current.json while recovering it.
        return "already"

    target_matches = (pointer_state == "valid"
                      and runtime.publish_target_matches(
                          current, package=pkg_id,
                          content_digest=content_digest))
    if target_matches:
        # Crash after the atomic pointer replace but before COMMITTED.
        runtime.mark_committed(run_dir, package=pkg_id)
        manifest.set_status(
            runtime.STATUS_PUBLISHED,
            recovered=True,
            recovery="current pointer already targets publish intent;"
                     " restored COMMITTED mark",
            publish={"package": str(pkg_path),
                     "current": str(Path(droot) / "packages" /
                                     "current.json"),
                     "memory": str(Path(droot) / "views" / "Memory.md"),
                     "l2_request": (str(Path(droot) / "packages" /
                                         f"{pkg_id}.l2-request.json")
                                    if (Path(droot) / "packages" /
                                        f"{pkg_id}.l2-request.json").is_file()
                                    else None),
                     "receipt_event": receipt.get("receipt_id")
                                      or receipt.get("id")})
        return "completed"

    if pointer_state == "corrupt":
        return _publish_failure(
            manifest,
            error="current pointer is present but corrupt; recovery refused"
                  " to guess a publish target")

    intent = runtime.load_publish_intent(run_dir)
    if intent is None and receipt.get("source") == "run-record":
        return _publish_failure(
            manifest,
            error="run receipt exists without a valid publish intent;"
                  " nothing was published")

    if intent is not None:
        expected = intent.get("expected_input_digest")
        if (isinstance(expected, str)
                and runtime.ledger_input_digest(ledger_dir) != expected):
            return _publish_failure(
                manifest,
                status=runtime.STATUS_OUTDATED,
                error="source ledger changed after the frozen publish intent;"
                      " recovery left the package inert")
        previous = intent.get("previous_pointer")
        if not runtime.pointer_matches(current, previous):
            # ``current`` is valid here (missing was handled by pointer
            # state); another run won the fence, so this old run is inert.
            return _publish_failure(
                manifest,
                error="current pointer advanced since this publish intent;"
                      " old run was not republished")
    elif pointer_state != "missing":
        # Legacy runs had no predecessor fence.  They can be recovered only
        # when current.json is genuinely absent; an existing pointer may be
        # a newer publish and must be preserved.
        return _publish_failure(
            manifest,
            error="legacy publish receipt cannot safely replace the current"
                  " pointer; old run was not republished")

    l2_path = Path(droot) / "packages" / f"{pkg_id}.l2-request.json"
    l2 = None
    if l2_path.is_file():
        try:
            loaded = json.loads(l2_path.read_text(encoding="utf-8"))
            l2 = loaded if isinstance(loaded, dict) else None
        except (OSError, ValueError):
            return _publish_failure(
                manifest, error="publish L2 request is unreadable;"
                               " recovery refused to publish")
    provenance = ((intent or {}).get("provenance")
                  if intent is not None else (doc.get("input") or {}))
    pub = _flip_pointer(droot, pkg, render_memory_md(pkg, []),
                        l2, provenance=provenance)
    runtime.mark_committed(run_dir, package=pkg_id)
    manifest.set_status(
        runtime.STATUS_PUBLISHED, recovered=True,
        publish={"package": str(pkg_path), **pub,
                 "receipt_event": receipt.get("receipt_id")
                                 or receipt.get("id")})
    return "completed"


def recover_pending_deepdream(ledger_dir: Path, droot: Path, *, exclude_run_id: str | None = None) -> list[dict]:
    """DeepDream-specific crash recovery (called under the task lock at
    the start of every deepdream run, BEFORE the generic recovery)."""
    out: list[dict] = []
    root = runtime.runs_dir(droot)
    if not root.is_dir():
        return out
    for run_dir in sorted(root.iterdir()):
        if run_dir.name == exclude_run_id:
            continue
        if not run_dir.is_dir():
            continue
        manifest = runtime.RunManifest(run_dir)
        doc = manifest.load()
        if not doc or doc.get("task_type") != "deepdream":
            continue
        if doc.get("status") not in runtime._LIVE_STATES:
            continue
        run_id = doc.get("run_id", run_dir.name)
        receipt = _receipt_for_run(ledger_dir, droot, run_id, doc)
        intent = runtime.load_publish_intent(run_dir)
        if receipt is not None and runtime.committed(run_dir) is None:
            outcome = complete_pending_publish(ledger_dir, droot, run_id)
            if outcome in ("completed", "already"):
                # pointer landed; continue as published (archive step
                # decides complete vs backup-failed below)
                pass
            else:
                status = (runtime.STATUS_OUTDATED if outcome == "outdated"
                          else runtime.STATUS_FAILED)
                out.append({"run_id": run_id, "status": status})
                continue
        elif runtime.committed(run_dir) is None:
            # Crash before a receipt (or before a valid local receipt after
            # the intent) means no publication is proven.
            phase = "publish intent" if intent is None else "run receipt"
            manifest.set_status(
                runtime.STATUS_FAILED, ended_at=runtime.now_iso(),
                recovered=True,
                recovery=f"interrupted before {phase} — nothing was"
                         " published",
                failure={"stage": "publish",
                         "error": f"interrupted before {phase}"})
            out.append({"run_id": run_id, "status": runtime.STATUS_FAILED})
            continue
        # receipt + COMMITTED: fall through to the generic archive-state
        # recovery by leaving the status live for it — but the generic
        # pass only understands COMMITTED semantics, which now hold
    return out


