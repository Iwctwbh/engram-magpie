"""Observe and run Dream consolidation over derived artifacts.

Uses the same engine as the CLI; the ledger remains read-only. L2 requests
are reported for later adjudication, never automatically applied here.
"""
from __future__ import annotations

import json
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request

from engram import paths as engram_paths
from engram.package import package_state

from ._deps import same_origin

router = APIRouter(prefix="/api/dream")


@router.get("/ai-log/{run_id}")
def ai_log(request: Request, run_id: str, tail: int = 50):
    """Read-only view of the per-run AI wire log (ai-calls.jsonl):
    every model request/response with sizes, durations and token usage.

    A run that exists but has no log yet (pre-logging run, AI disabled,
    or first call still in flight) is 200 with empty entries — the UI
    must be able to tell that apart from an unknown run."""
    from ._deps import run_dir as _run_dir
    run_dir = _run_dir(request, run_id)
    path = run_dir / "ai-calls.jsonl"
    entries: list = []
    if path.is_file():
        tail = max(1, min(tail, 500))
        for line in path.read_text(encoding="utf-8").splitlines()[-tail:]:
            try:
                entries.append(json.loads(line))
            except ValueError:
                entries.append({"unparsed": line[:200]})
    from fastapi.responses import JSONResponse
    return JSONResponse(
        {"run_id": run_id, "entries": entries, "has_log": path.is_file()},
        headers={"Cache-Control": "no-store"})


@router.get("/status")
def status(request: Request):
    snap = request.app.state.snapshots
    s = snap.get()
    ledger_dir = Path(request.app.state.ledger_dir)
    derived = getattr(request.app.state, "derived_root", None)
    pkg, state, reason = package_state(ledger_dir, derived, s)

    out = {
        "implemented": True,
        "engine": "engram dream — derived package consolidation",
        "job": request.app.state.dream_job.get(),
        "package_status": state,
        "reason": reason,
        "run_command": "engram dream --ledger <ledger-dir>"
                       " [--resume-run-id <run-id>]",
        "ledger": {
            "fingerprint": s.fingerprint,
            "event_count": s.event_count,
        },
    }
    # last recorded run (any status) from the shared run manifests (P0)
    try:
        from engram import dream_runtime
        recorded = dream_runtime.list_runs(derived)
        if recorded:
            out["last_run"] = recorded[0]
    except OSError:
        pass
    if pkg is not None:
        out["package"] = {
            "id": pkg.get("id"),
            "algorithm_version": pkg.get("algorithm_version"),
            "event_count": pkg.get("event_count"),
            "ledger_fingerprint": pkg.get("ledger_fingerprint"),
            "embedding": pkg.get("embedding"),
            "watchlist_pairs": len(pkg.get("watchlist", [])),
        }
        l2_path = engram_paths.packages_dir(
            ledger_dir, derived) / f"{pkg.get('id')}.l2-request.json"
        if l2_path.is_file():
            try:
                l2 = json.loads(l2_path.read_text(encoding="utf-8"))
                out["l2_request"] = {
                    "open_items": len(l2.get("items", [])),
                    "how_to_respond": l2.get("how_to_respond"),
                }
            except ValueError:
                out["l2_request"] = {"open_items": None,
                                     "error": "l2 request unreadable"}
    return out


@router.post("/run", status_code=202)
def run(request: Request, ai: bool = False, force_rejudge: bool = False,
        resume_run_id: str | None = None):
    same_origin(request)
    from .settings import read_config
    config, _ = read_config(request.app.state.config_path)
    from engram.ai_dream import configured
    try:
        ai_config = configured(config) if ai else None
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    if resume_run_id:
        from ..core.resume import ResumeRejected, get_resume_info
        try:
            info = get_resume_info(request.app.state.ledger_dir,
                                   request.app.state.derived_root,
                                   resume_run_id, "dream",
                                   ai_config=ai_config)
            if info.get("ai_enabled") and ai_config is None:
                raise ResumeRejected(
                    "resuming an AI-enabled Dream run requires AI to remain enabled",
                    status_code=409)
        except ResumeRejected as exc:
            raise HTTPException(exc.status_code, detail=exc.reason) from exc
    return request.app.state.dream_job.start(
        backend=config.get("embed_backend"), ai_config=ai_config,
        force_rejudge=force_rejudge, resume_run_id=resume_run_id)


@router.post("/stop-ai")
def stop_ai(request: Request):
    same_origin(request)
    return request.app.state.dream_job.stop_ai()


@router.get("/job")
def job(request: Request):
    return request.app.state.dream_job.get()


@router.post("/refresh-graph", status_code=202)
def refresh_graph(request: Request, run_id: str | None = None):
    """Retry the read-side graph refresh for an already published Dream.

    This endpoint intentionally never calls the Dream engine: a broken or
    temporarily unavailable graph projection must not trigger another paid
    semantic adjudication run.
    """
    same_origin(request)
    try:
        return request.app.state.dream_job.retry_graph(run_id)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
