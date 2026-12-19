"""Asset surface for the web UI (PLAN-file-image-memory §13-P5).

Scope decisions, per the plan:
- PREVIEW serves the derived THUMBNAIL only, never original bytes, and
  never Base64 in JSON (§9). Restricted assets are refused outright —
  their export path is the explicit CLI contract.
- Thumbnail requests ENQUEUE and return (§8.1): a request thread never
  decodes a large original. The worker pass is a separate, explicit
  maintenance action.
- Import/fetch are same-origin writes through the trusted engine path
  (the plan extends the web surface beyond the old read-only contract
  for exactly this surface; everything also works from the CLI).
- Purge is DRY-RUN ONLY here (§12): physical erasure requires the
  explicit CLI `--apply` authorization.
"""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse

from engram import paths as paths_mod
from engram import replay as replay_mod
from engram.application import asset_sync
from engram.application import assets as assets_mod
from engram.application import media as media_mod
from engram.application import purge as purge_mod

from ._deps import same_origin

router = APIRouter(prefix="/api/assets")

_MAX_IMPORT_BYTES = 100 * 1024 * 1024      # §15.2 default copy cap
_TARGETS_QUERY = Query()                   # repeated ?target= (B008-free)


def _norm_digest(raw: str) -> str:
    try:
        return paths_mod.normalize_asset_digest(raw)
    except (TypeError, ValueError) as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("")
def list_assets(request: Request):
    led = request.app.state.ledger_dir
    conn, _meta = replay_mod.replay(led)
    try:
        rows = conn.execute(
            "SELECT digest, payload_json FROM memory_assets"
            " ORDER BY digest").fetchall()
    finally:
        conn.close()
    out = []
    for digest, payload_json in rows:
        payload = json.loads(payload_json)
        if payload.get("sensitivity", "private") == "restricted":
            continue
        status = media_mod.thumbnail_status(led, digest)
        out.append({
            "digest": digest, "media_type": payload.get("media_type"),
            "byte_size": payload.get("byte_size"),
            "sensitivity": payload.get("sensitivity", "private"),
            "caption": payload.get("caption"),
            "availability": assets_mod.availability_of(led, digest),
            "thumbnail": status["status"],
        })
    return {"assets": out, "count": len(out)}


@router.get("/panel")
def asset_panel(request: Request, remote: str | None = None):
    """Capacity / orphans / sync-state panel (§15.1: numbers that
    explain themselves, never one unexplainable total)."""
    led = request.app.state.ledger_dir
    orphans = assets_mod.orphans_report(led)
    unique = _tree_bytes_summary(led)
    thumbs = media_mod.thumbnail_counts(led)
    sync = None
    if remote:
        sync = asset_sync.sync_status(
            led, asset_sync.FilesystemProvider(remote))["counts"]
    return {
        "unique_original_bytes": unique["total"],
        "object_count": unique["count"],
        "unreferenced_objects": len(orphans["unreferenced_objects"]),
        "unreferenced_bytes": sum(e["byte_size"] for e in
                                  orphans["unreferenced_objects"]),
        "stale_quarantine": len(orphans["stale_quarantine"]),
        "thumbnails": thumbs,
        "sync": sync,
        "note": "普通 Git 不保存对象正文；派生缓存可清空重建；未引用对象"
                "只是 GC 候选，删除需显式操作",
    }


def _tree_bytes_summary(ledger_dir: Path) -> dict:
    total, count = 0, 0
    root = paths_mod.objects_dir(ledger_dir) / "sha256"
    if root.is_dir():
        for p in root.glob("*/*"):
            if p.is_file():
                try:
                    total += p.stat().st_size
                    count += 1
                except OSError:
                    pass
    return {"total": total, "count": count}


@router.get("/purge-dry-run")
def asset_purge_dry_run(request: Request,
                        target: list[str] = _TARGETS_QUERY):
    """Purge dry-run over the asset surface — report only. Physical
    erasure is the explicit CLI `engram purge --apply [--purge-assets]`
    authorization path."""
    try:
        report = purge_mod.plan_purge(request.app.state.ledger_dir, target)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    report.pop("derived_root", None)
    report.pop("adjudications_root", None)
    return report


@router.get("/{digest}")
def asset_detail(request: Request, digest: str):
    shown = assets_mod.show_asset(
        request.app.state.ledger_dir, _norm_digest(digest))
    if not shown["registered"]:
        raise HTTPException(404, f"unknown asset {digest!r}")
    if shown.get("payload", {}).get("sensitivity") == "restricted":
        raise HTTPException(
            403, "restricted asset details are not available on the web"
                 " surface; use the explicit CLI export contract")
    return shown


@router.get("/{digest}/preview")
def asset_preview(request: Request, digest: str):
    """Controlled preview (§9): the derived thumbnail only. 202 when the
    thumbnail is not ready yet; 403 for restricted assets."""
    led = request.app.state.ledger_dir
    digest = _norm_digest(digest)
    row = assets_mod.asset_row(led, digest)
    if row is None:
        raise HTTPException(404, f"unknown asset {digest!r}")
    if row.get("payload", {}).get("sensitivity") == "restricted":
        raise HTTPException(
            403, "restricted asset: preview is refused on the web"
            " surface; export requires the explicit CLI contract")
    status = media_mod.thumbnail_status(led, digest)
    if status["status"] != "ready":
        return {"status": status["status"],
                "detail": "thumbnail not ready — POST"
                          " /api/assets/{digest}/thumbnail to queue it"}
    path = media_mod.thumbnail_path(led, digest)
    return FileResponse(path, media_type="image/webp",
                        headers={"Cache-Control":
                                 "public, max-age=86400, immutable"})


@router.post("/{digest}/thumbnail")
def request_asset_thumbnail(request: Request, digest: str):
    """Queue-only (§8.1): enqueues, never decodes in the request
    thread. Drain explicitly via POST /api/assets/thumbnails/run."""
    same_origin(request)
    led = request.app.state.ledger_dir
    digest = _norm_digest(digest)
    if assets_mod.asset_row(led, digest) is None:
        raise HTTPException(404, f"unknown asset {digest!r}")
    result = media_mod.request_thumbnail(led, digest)
    return {"queued": result["queued"], "status": result["status"],
            "digest": digest}


@router.post("/thumbnails/run")
def run_thumbnails(request: Request, limit: int = 8):
    """Explicit maintenance action: the worker pass (decoding happens
    HERE, in a dedicated maintenance call — never in a preview
    request)."""
    same_origin(request)
    results = media_mod.run_pending(request.app.state.ledger_dir,
                                    limit=limit)
    return {"processed": len(results), "results": results}


@router.post("/import")
async def web_import_asset(request: Request, filename: str = "file.bin",
                           caption: str | None = None,
                           meaning: str | None = None,
                           sensitivity: str | None = None,
                           memory_text: str | None = None):
    """Import a file through the trusted engine path (object first,
    ledger second). Raw binary body + query parameters — no multipart
    dependency, and the Content-Length is checked against the §15.2 cap
    before the body is read."""
    same_origin(request)
    led = request.app.state.ledger_dir
    length = int(request.headers.get("content-length") or 0)
    if length <= 0 or length > _MAX_IMPORT_BYTES:
        raise HTTPException(
            413, f"import body must be 1..{_MAX_IMPORT_BYTES} bytes"
                 " (larger files: CLI import with --override-size)")
    body = await request.body()
    qdir = paths_mod.quarantine_dir(led)
    qdir.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix="webimport-", dir=qdir)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(body)
        report = assets_mod.import_file(
            led, tmp_name, caption=caption, meaning=meaning,
            sensitivity=sensitivity, memory_text=memory_text,
            source_name=filename if filename and filename != "file.bin"
            else None)
    except (OSError, ValueError) as exc:
        raise HTTPException(400, f"import rejected: {exc}") from exc
    finally:
        Path(tmp_name).unlink(missing_ok=True)
    return {"digest": report.digest, "media_type": report.media_type,
            "byte_size": report.byte_size,
            "registered": report.registered,
            "deduplicated": report.deduplicated,
            "event_ids": report.event_ids}


@router.post("/{digest}/fetch")
def web_fetch_asset(request: Request, digest: str, remote: str):
    """缺失修复 (P5): materialize a remote-only object locally; the
    transfer re-verifies the digest and refuses tampered bytes."""
    same_origin(request)
    led = request.app.state.ledger_dir
    digest = _norm_digest(digest)
    report = asset_sync.fetch_missing(
        led, asset_sync.FilesystemProvider(remote), digests=[digest])
    if report["failed"]:
        raise HTTPException(409, report["failed"][0]["error"])
    return {"fetched": report["fetched"]}
