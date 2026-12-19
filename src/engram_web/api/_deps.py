"""Shared API guards: same-origin write fence, run-id resolution, query length,
zip download.  One home so eight endpoints never drift into hand-rolled
variants again (they had: one extracted helper + two inline quote-style
copies). The bare run-id grammar lives in ``core/run_ids`` (no FastAPI
dependency there)."""
from __future__ import annotations

import tempfile
import zipfile
from pathlib import Path

from fastapi import HTTPException, Request
from fastapi.responses import StreamingResponse

from engram import dream_runtime

from ..core.run_ids import valid_run_id


def same_origin(request: Request) -> None:
    """Write endpoints: browser cross-origin posts are refused (DNS-rebinding
    pages would pass a Host check, so Origin/sec-fetch-site is the fence)."""
    if getattr(request.state, "panel_authenticated", False):
        return
    origin = request.headers.get("origin")
    if (origin and origin != str(request.base_url).rstrip("/")) or \
            request.headers.get("sec-fetch-site") == "cross-site":
        raise HTTPException(status_code=403,
                            detail="same-origin request required")


def run_dir(request: Request, run_id: str, *, task: str | None = None,
            message: str = "unknown run") -> Path:
    """Resolve a run id to its directory, fencing traversal and unknowns."""
    if not valid_run_id(run_id, task=task):
        raise HTTPException(404, message)
    root = dream_runtime.runs_dir(request.app.state.derived_root)
    path = (root / run_id).resolve()
    if path.parent != root.resolve() or not path.is_dir():
        raise HTTPException(404, message)
    return path


def check_query_chars(q: str, max_chars: int) -> None:
    """Reject over-long queries before any provider runs (same message the
    engine's RetrievalConfig raises — 400 at the boundary, not a 500)."""
    if len(q.strip()) > max_chars:
        raise HTTPException(status_code=400,
                            detail=f"query exceeds {max_chars} characters")


def zip_download(entries, *, filename: str):
    """Stream (path, arcname) pairs as one zip download — the shared
    shape of the run-audit and history-archive exports.

    Spooled to disk past 8 MiB so a big bundle never pins the heap; the
    spool is closed by the response generator's finally after streaming
    (deliberately not a ``with`` here: the generator outlives this
    handler)."""
    buffer = tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024)  # noqa: SIM115
    try:
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as bundle:
            for path, arcname in entries:
                bundle.write(path, arcname)
        buffer.seek(0)
    except BaseException:
        buffer.close()
        raise

    def chunks():
        try:
            while chunk := buffer.read(64 * 1024):
                yield chunk
        finally:
            buffer.close()
    return StreamingResponse(chunks(), media_type="application/zip", headers={
        "Content-Disposition": f'attachment; filename="{filename}"'})
