"""Web/CLI preflight for continuing an interrupted Dream run.

The engine owns the authoritative resume contract in
``dream_runtime.resume_info``.  This module adds the HTTP-safe path and
shape checks before a background thread is started, so malformed or stale
requests return a useful 4xx immediately.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

from engram import dream_runtime

from .run_ids import valid_run_id as _valid_run_id

_TASK_PREFIX = {"dream": "dream-", "deepdream": "deepdream-"}


class ResumeRejected(ValueError):
    """A resume request failed before a worker was launched."""

    def __init__(self, reason: str, *, status_code: int = 409):
        super().__init__(reason)
        self.reason = reason
        self.status_code = status_code


def _run_dir(derived_root: str | Path, run_id: str, task_type: str) -> Path:
    if task_type not in _TASK_PREFIX:
        raise ResumeRejected(f"unknown task type {task_type!r}", status_code=400)
    if not isinstance(run_id, str) or not _valid_run_id(run_id):
        raise ResumeRejected("resume_run_id has an invalid run id", status_code=400)
    if not run_id.startswith(_TASK_PREFIX[task_type]):
        raise ResumeRejected(
            f"resume run {run_id!r} belongs to another task type",
            status_code=409,
        )
    root = dream_runtime.runs_dir(derived_root).resolve()
    path = (root / run_id).resolve()
    if path.parent != root or not path.is_dir():
        raise ResumeRejected(f"resume run {run_id!r} was not found", status_code=404)
    return path


def get_resume_info(ledger_dir: str | Path, derived_root: str | Path,
                    run_id: str, task_type: str,
                    ai_config: Any = None) -> dict:
    """Return the engine's read-only eligibility result or raise 4xx-safe.

    The engine helper (``dream_runtime.resume_info``) is the sole source for
    input, strategy, model, and same-run AI checks; this module computes the
    strategy binding through the public ``ai_enhance.strategy_of``.
    """
    run_dir = _run_dir(derived_root, run_id, task_type)
    doc = dream_runtime.RunManifest(run_dir).load()
    if not doc:
        raise ResumeRejected("resume run manifest is unreadable", status_code=409)
    strategy = None
    if ai_config is not None:
        try:
            from engram.dream.ai_enhance import strategy_of
            strategy = strategy_of(ai_config)
        except (TypeError, ValueError, KeyError) as exc:
            raise ResumeRejected(str(exc), status_code=409) from exc
    try:
        info = dream_runtime.resume_info(
            Path(ledger_dir), Path(derived_root), run_id, task_type,
            strategy=strategy, ai_requested=ai_config is not None)
    except (OSError, ValueError) as exc:
        raise ResumeRejected(str(exc), status_code=409) from exc
    if not isinstance(info, dict):
        raise ResumeRejected("resume eligibility response is invalid",
                             status_code=409)
    if not info.get("eligible", info.get("can_resume", False)):
        raise ResumeRejected(
            str(info.get("reason") or "run cannot be resumed"),
            status_code=409,
        )
    return {**info, "run_id": run_id, "task_type": task_type}


def validate_as_of(derived_root: str | Path, run_id: str,
                   requested_as_of: str | None) -> None:
    """Reject a DeepDream resume that changes its frozen audit instant."""
    if requested_as_of is None:
        return
    run_dir = dream_runtime.runs_dir(derived_root) / run_id
    report_path = run_dir / "report.json"
    recorded = None
    try:
        import json
        report = json.loads(report_path.read_text(encoding="utf-8"))
        if isinstance(report, dict):
            recorded = report.get("as_of")
    except (OSError, ValueError):
        report = dream_runtime.RunManifest(run_dir).load()
        recorded = report.get("as_of") if isinstance(report, dict) else None
    if not isinstance(recorded, str):
        return
    try:
        wanted_dt = datetime.fromisoformat(requested_as_of)
        recorded_dt = datetime.fromisoformat(recorded)
    except ValueError as exc:
        raise ResumeRejected(f"invalid resume as_of: {exc}", status_code=400) from exc
    if wanted_dt.tzinfo is None:
        raise ResumeRejected("resume as_of must include timezone", status_code=400)
    if recorded_dt.tzinfo is None:
        raise ResumeRejected(
            "interrupted run has a timezone-less as_of; cannot safely resume",
            status_code=409,
        )
    if wanted_dt != recorded_dt:
        raise ResumeRejected(
            "resume must keep the interrupted run's as_of instant",
            status_code=409,
        )


def annotate_run(ledger_dir: str | Path, derived_root: str | Path,
                 record: dict, *, task_type: str,
                 ai_config: Any = None) -> dict:
    """Add ``resumable`` and a human reason to a run summary.

    Listing is best-effort and must remain read-only: malformed legacy runs
    are shown with ``resumable=false`` instead of breaking the entire list.
    """
    out = dict(record)
    run_id = out.get("run_id")
    try:
        info = get_resume_info(ledger_dir, derived_root, run_id, task_type,
                               ai_config=ai_config)
    except ResumeRejected as exc:
        out["resumable"] = False
        out["resume_reason"] = exc.reason
    else:
        out["resumable"] = True
        out["resume_reason"] = info.get("reason")
        out["resume_info"] = {
            "ai_enabled": info.get("ai_enabled"),
            "restored_groups": info.get("restored_groups", 0),
        }
    return out


__all__ = ["ResumeRejected", "annotate_run", "get_resume_info",
           "validate_as_of"]
