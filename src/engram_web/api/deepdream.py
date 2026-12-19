"""DeepDream web surface: start/join/cancel tasks, read reports.

The ledger's write boundary stays exactly where PLAN-deepdream puts it:
the web STARTS the same engine the CLI runs (receipts flow through the
engine, never a bespoke web write path), and everything else here is
read-only over derived artifacts. Report/diff/manifest reads resolve
strictly inside <derived>/runs/<run_id>/."""
from __future__ import annotations

import re
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

from engram import dream_runtime

from ..core.run_records import ensure_stats, intent_view, receipt_view
from ._deps import same_origin

router = APIRouter(prefix="/api/deepdream")


def _run_dir(request: Request, run_id: str) -> Path:
    from ._deps import run_dir as _shared_run_dir
    return _shared_run_dir(request, run_id, task="deepdream",
                           message="unknown DeepDream run")


def _artifact(request: Request, run_id: str, name: str) -> Path:
    run = _run_dir(request, run_id)
    path = (run / name).resolve()
    if not path.is_relative_to(run) or not path.is_file():
        raise HTTPException(404, "artifact not found")
    return path


def _manifest_view(run: Path) -> dict:
    """Return a run manifest with receipt/intent compatibility fields.

    Old runs only carry ``publish_receipt_event`` (a source-ledger event
    id).  New runs keep the same alias but persist the authoritative receipt
    and intent files beside the manifest; readers expose both shapes without
    rewriting the historical record.
    """
    doc = dream_runtime.RunManifest(run).load()
    receipt = dream_runtime.load_publish_receipt(run)
    intent = dream_runtime.load_publish_intent(run)
    if receipt is not None:
        doc.setdefault("publish_receipt_id", receipt.get("receipt_id"))
        doc.setdefault("publish_receipt", receipt_view(
            receipt, path=str(run / "publish_receipt.json")))
        doc.setdefault("receipt_source", "run-record")
    elif doc.get("publish_receipt_event"):
        doc.setdefault("publish_receipt_id",
                       doc.get("publish_receipt_event"))
        doc.setdefault("publish_receipt", {
            "receipt_id": doc.get("publish_receipt_event"),
            "source": "legacy-ledger",
        })
        doc.setdefault("receipt_source", "legacy-ledger")
    if intent is not None:
        doc.setdefault("publish_intent", intent_view(
            intent, path=str(run / "PUBLISH_INTENT.json")))
    ensure_stats(doc, doc)
    return doc


@router.get("/status")
def status(request: Request):
    job = request.app.state.deepdream_job
    out = {
        "implemented": True,
        "engine": "engram deepdream — full audit + consolidation",
        "job": job.get(),
        "modes": list(job.MODES),
        "run_command": "engram deepdream --audit-only | --consolidate"
                       " --ledger <ledger-dir> [--resume-run-id <run-id>]",
    }
    return out


@router.post("/run", status_code=202)
def run(request: Request, mode: str = "audit-only",
        as_of: str | None = None, ai: bool = False,
        resume_run_id: str | None = None):
    same_origin(request)
    # validate as_of up front: a malformed or naive value is a 400,
    # not a 202 followed by an async job failure
    from engram.deepdream import resolve_as_of
    if as_of is not None:
        try:
            resolve_as_of(as_of)
        except (TypeError, ValueError) as exc:
            raise HTTPException(400, f"invalid as_of: {exc}") from exc
    try:
        from engram.ai_dream import configured

        from .settings import read_config
        config, _ = read_config(request.app.state.config_path)
        ai_config = configured(config) if ai and mode == 'consolidate' else None
        if resume_run_id:
            if mode == "audit-only":
                raise HTTPException(
                    409,
                    "audit-only has no publication to continue; start a new audit")
            from ..core.resume import ResumeRejected, get_resume_info, validate_as_of
            try:
                info = get_resume_info(request.app.state.ledger_dir,
                                       request.app.state.derived_root,
                                       resume_run_id, "deepdream",
                                       ai_config=ai_config)
                if info.get("ai_enabled") and ai_config is None:
                    raise ResumeRejected(
                        "resuming an AI-enabled DeepDream run requires AI to remain enabled",
                        status_code=409)
                validate_as_of(request.app.state.derived_root, resume_run_id,
                               as_of)
            except ResumeRejected as exc:
                raise HTTPException(exc.status_code,
                                    detail=exc.reason) from exc
        job = request.app.state.deepdream_job
        return job.start(mode=mode, as_of=as_of, backend=config.get('embed_backend'),
                         ai_config=ai_config, resume_run_id=resume_run_id)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.post("/cancel")
def cancel(request: Request):
    same_origin(request)
    return request.app.state.deepdream_job.cancel()


@router.post("/stop-ai")
def stop_ai(request: Request):
    same_origin(request)
    return request.app.state.deepdream_job.stop_ai()


@router.get("/job")
def job(request: Request):
    return request.app.state.deepdream_job.get()


@router.get("/runs")
def runs(request: Request):
    derived = request.app.state.derived_root
    root = dream_runtime.runs_dir(derived)
    from ..core.resume import annotate_run
    from ..core.run_records import manifest_stats, stats_aliases
    out = []
    for rec in dream_runtime.list_runs(derived):
        if rec["task_type"] != "deepdream":
            continue
        run_dir = root / rec["run_id"]
        manifest = dream_runtime.RunManifest(run_dir).load()
        report = manifest.get("report") or {}
        diff = manifest.get("diff") or {}
        summary = {
            **rec,
            "ledger_lines": (manifest.get("input") or {}).get("ledger_lines"),
            "archive_id": _archive_id(derived, rec.get("archive")),
            "has_report": bool(report.get("json")),
            "has_diff": bool(diff.get("json")),
            "findings": (manifest.get("candidate") or {})
            .get("findings"),
            "hard_failed": bool((manifest.get("gates") or {})
                                .get("hard_problems")),
            "resumed": bool(manifest.get("resumed")),
            **stats_aliases(manifest_stats(manifest)),
        }
        out.append(annotate_run(request.app.state.ledger_dir, derived,
                                summary, task_type="deepdream"))
    return {"runs": out}


def _archive_id(derived, archive):
    if not archive:
        return None
    path = Path(archive).resolve()
    if (path.parent == (Path(derived) / "history").resolve()
            and re.fullmatch(r"\d{8}-\d{6}(?:-\d+)?", path.name)
            and (path / "manifest.json").is_file()):
        return path.name
    return None


@router.get("/runs/{run_id}/download")
def download_run(request: Request, run_id: str):
    """Export the preserved audit input and outputs, never the live ledger."""
    run = _run_dir(request, run_id)
    doc = dream_runtime.RunManifest(run).load()
    if doc.get("status") in dream_runtime.LIVE_STATES:
        raise HTTPException(409, "wait for the run to finish")
    from ._deps import zip_download
    candidates = [run / name for name in
                  ("manifest.json", "report.json", "report.md",
                   "diff.json", "ai-calls.jsonl",
                   "publish_receipt.json", "PUBLISH_INTENT.json")]
    candidates.extend((run / "frozen" / "ledger").glob("*.jsonl"))
    return zip_download(
        [(path, f"{run_id}/{path.relative_to(run).as_posix()}")
         for path in candidates
         if path.is_file() and path.resolve().is_relative_to(run)],
        filename=f"{run_id}-audit.zip")


@router.get("/runs/{run_id}/report")
def report(request: Request, run_id: str):
    return FileResponse(_artifact(request, run_id, "report.json"),
                        media_type="application/json",
                        filename=f"{run_id}-report.json")


@router.get("/runs/{run_id}/report.md")
def report_md(request: Request, run_id: str):
    return FileResponse(_artifact(request, run_id, "report.md"),
                        media_type="text/markdown; charset=utf-8",
                        filename=f"{run_id}-report.md")


@router.get("/runs/{run_id}/diff")
def diff(request: Request, run_id: str):
    return FileResponse(_artifact(request, run_id, "diff.json"),
                        media_type="application/json",
                        filename=f"{run_id}-diff.json")


@router.get("/runs/{run_id}/manifest")
def run_manifest(request: Request, run_id: str):
    path = _artifact(request, run_id, "manifest.json")
    try:
        data = _manifest_view(path.parent)
    except (OSError, ValueError, TypeError) as exc:
        raise HTTPException(409, "run manifest unreadable") from exc
    return data
