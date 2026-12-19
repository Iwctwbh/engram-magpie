"""Read historical Dream snapshots without changing the live ledger."""
import json
import re
import shutil
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

from ..core.drill import drill
from ..core.run_records import intent_view, receipt_view
from ..core.snapshot import Snapshots
from ._deps import same_origin

router = APIRouter(prefix="/api/dream/history")


def _root(request):
    return Path(request.app.state.derived_root) / "history"


def _run(request, run_id):
    root = _root(request).resolve()
    if not re.fullmatch(r"\d{8}-\d{6}(?:-\d+)?", run_id):
        raise HTTPException(404, "unknown Dream snapshot")
    path = (root / run_id).resolve()
    if path.parent != root or not (path / "manifest.json").is_file():
        raise HTTPException(404, "unknown Dream snapshot")
    return path


def _file(run, name):
    path = (run / name).resolve()
    if not path.is_relative_to(run.resolve()) or not path.is_file():
        raise HTTPException(404, "snapshot file not found")
    return path


def _manifest(run):
    try:
        data = json.loads(_file(run, "manifest.json").read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise TypeError("invalid manifest")
        # New DeepDream archives carry the run receipt and intent in the
        # audit bundle.  Backups created during the transition may have the
        # files but no summary fields in their manifest, so enrich the
        # response in memory while preserving the frozen files.
        receipt_path = run / "audit" / "publish-receipt.json"
        if not isinstance(data.get("publish_receipt"), dict) \
                and receipt_path.is_file():
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            if isinstance(receipt, dict):
                data["publish_receipt"] = receipt_view(
                    receipt, path="audit/publish-receipt.json")
                data.setdefault("receipt_event",
                                data["publish_receipt"].get("receipt_id"))
                data.setdefault("receipt_source", "run-record")
        intent_path = run / "audit" / "publish-intent.json"
        if not isinstance(data.get("publish_intent"), dict) \
                and intent_path.is_file():
            intent = json.loads(intent_path.read_text(encoding="utf-8"))
            if isinstance(intent, dict):
                data["publish_intent"] = intent_view(
                    intent, path="audit/publish-intent.json")
        # Archive manifests predate the normalized counter block.  Read the
        # corresponding live run record when it still exists; this does not
        # alter the frozen backup and keeps history cards aligned with the
        # live DeepDream/Dream details.
        run_id = data.get("run_id")
        if run_id and not isinstance(data.get("stats"), dict):
            from engram import dream_runtime

            from ..core.run_records import ensure_stats
            live = dream_runtime.RunManifest(
                dream_runtime.runs_dir(run.parent.parent) / str(run_id)).load()
            if live:
                ensure_stats(data, live)
        return data
    except (TypeError, ValueError, OSError) as exc:
        raise HTTPException(409, "snapshot manifest is unreadable") from exc


def _files(run):
    return [str(p.relative_to(run)).replace("\\", "/")
            for p in sorted(run.rglob("*")) if p.is_file()
            and p.resolve().is_relative_to(run.resolve())]


@router.get("")
def history(request: Request):
    root = _root(request)
    runs = []
    if root.is_dir():
        for p in root.iterdir():
            if not re.fullmatch(r"\d{8}-\d{6}(?:-\d+)?", p.name):
                continue
            try:
                run = _run(request, p.name)
                manifest = _manifest(run)
                files = _files(run)
                # PLAN-deepdream P0: typed listing. Legacy manifests
                # (pre-P0 backups) carry no task_type/status — they are
                # dream archives by construction and were only written
                # on success, so the defaults are honest.
                runs.append({"id": p.name,
                             "task_type": manifest.get("task_type", "dream"),
                             "status": manifest.get("status", "complete"),
                             "run_only": False,
                             **manifest, "files": files,
                             "bytes": sum(_file(run, f).stat().st_size
                                          for f in files)})
            except HTTPException:
                continue
    # run records without a live archive (failed / backup-failed /
    # crashed tasks, or archives the user deleted) — the run manifest
    # IS the record, nothing to browse
    from engram import dream_runtime
    from engram_web.core.resume import annotate_run
    from engram_web.core.run_records import manifest_stats, stats_aliases
    for rec in dream_runtime.list_runs(root.parent):
        has_report = False
        stats = None
        try:
            doc = dream_runtime.RunManifest(
                dream_runtime.runs_dir(root.parent) / rec["run_id"]).load()
            has_report = bool((doc.get("report") or {}).get("json"))
            if doc:
                stats = manifest_stats(doc)
        except OSError:
            pass
        if rec.get("archive"):
            # archived run: the history entry covers it — but only
            # while that archive still exists on disk. Deleting a
            # backup must not erase the run record too (P3); a run
            # whose archive was deleted stays visible as run_only.
            if (Path(rec["archive"]) / "manifest.json").is_file():
                continue
            annotated = annotate_run(request.app.state.ledger_dir,
                                     root.parent, rec,
                                     task_type=rec.get("task_type", "dream"))
            runs.append({"id": rec["run_id"],
                         "recorded_at": rec.get("started_at"),
                         "task_type": rec.get("task_type", "dream"),
                         "status": rec.get("status", "unknown"),
                         "run_only": True, "archive_deleted": True,
                         "files": [], "bytes": 0,
                         "package": rec.get("package"),
                         "has_report": has_report,
                         "receipt_event": rec.get("receipt_event"),
                         "receipt_source": rec.get("receipt_source"),
                         "publish_receipt": rec.get("publish_receipt"),
                         "publish_intent": rec.get("publish_intent"),
                         **stats_aliases(stats),
                         "resumable": annotated.get("resumable"),
                         "resume_reason": annotated.get("resume_reason")})
            runs[-1]["mode"] = rec.get("mode")
            continue
        annotated = annotate_run(request.app.state.ledger_dir,
                                 root.parent, rec,
                                 task_type=rec.get("task_type", "dream"))
        runs.append({"id": rec["run_id"],
                     "recorded_at": rec.get("started_at"),
                     "task_type": rec.get("task_type", "dream"),
                     "status": rec.get("status", "unknown"),
                     "run_only": True, "files": [], "bytes": 0,
                     "package": rec.get("package"),
                     "has_report": has_report,
                     "receipt_event": rec.get("receipt_event"),
                     "receipt_source": rec.get("receipt_source"),
                     "publish_receipt": rec.get("publish_receipt"),
                     "publish_intent": rec.get("publish_intent"),
                     **stats_aliases(stats),
                     "resumable": annotated.get("resumable"),
                     "resume_reason": annotated.get("resume_reason")})
        runs[-1]["mode"] = rec.get("mode")
    runs.sort(key=lambda r: (r.get("recorded_at") or "", r["id"]),
              reverse=True)
    last = runs[0].get("recorded_at") if runs else None
    try:
        saved = json.loads((root.parent / "dream-last-run.json").read_text(encoding="utf-8"))
        last = max(filter(None, [last, saved.get("recorded_at")]), default=None)
    except (OSError, ValueError, AttributeError):
        pass
    return {"last_run_at": last,
            "runs": runs}


@router.get("/{run_id}")
def preview(request: Request, run_id: str):
    run = _run(request, run_id)
    manifest = _manifest(run)
    package = manifest.get("package", "")
    if not re.fullmatch(r"baseline-[0-9a-f]{12}", package):
        raise HTTPException(409, "invalid archived package")
    try:
        pkg = json.loads(_file(run, f"memory/{package}.json").read_text(encoding="utf-8"))
        from engram.domain.codec import content_sha256
        digest = content_sha256({k: v for k, v in pkg.items() if k not in ("id", "content_digest")})
        if digest != pkg.get("content_digest") or digest != manifest.get("package_content_digest"):
            raise ValueError("package digest mismatch")
    except (ValueError, OSError, AttributeError) as exc:
        raise HTTPException(409, "archived package failed integrity check") from exc
    return {"id": run_id, "manifest": manifest, "rows": pkg["rows"],
            "watchlist": pkg.get("watchlist", []), "files": _files(run)}


@router.get("/{run_id}/download")
def download_all(request: Request, run_id: str):
    run = _run(request, run_id)
    from ._deps import zip_download
    return zip_download(
        [(_file(run, name), f"{run_id}/{name}") for name in _files(run)],
        filename=f"dream-{run_id}.zip")


def _last_recorded_at(derived: Path) -> tuple[str | None, dict]:
    """(last recorded_at over remaining archives + run records + the
    saved dream-last-run.json, saved document) — the same merge the
    full history() listing performs, without rebuilding it. The saved
    document is returned so delete() can preserve engine-written
    fields instead of collapsing them to recorded_at."""
    stamps: list[str] = []
    root = derived / "history"
    if root.is_dir():
        for p in root.iterdir():
            try:
                doc = json.loads((p / "manifest.json")
                                 .read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if isinstance(doc, dict) and doc.get("recorded_at"):
                stamps.append(str(doc["recorded_at"]))
    try:
        from engram import dream_runtime
        for rec in dream_runtime.list_runs(derived):
            if rec.get("started_at"):
                stamps.append(rec["started_at"])
    except OSError:
        pass
    saved: dict = {}
    try:
        loaded = json.loads((derived / "dream-last-run.json")
                            .read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            saved = loaded
            if loaded.get("recorded_at"):
                stamps.append(str(loaded["recorded_at"]))
    except (OSError, ValueError):
        pass
    return max(filter(None, stamps), default=None), saved


@router.delete("/{run_id}")
def delete(request: Request, run_id: str):
    same_origin(request)
    with request.app.state.dream_job.lock:
        if request.app.state.dream_job.state["status"] in {
                "running", "graph-refreshing"}:
            raise HTTPException(409, "wait for the running Dream to finish")
        # cross-process guard (P0): a CLI dream in another process may be
        # writing archives right now — refuse rather than race it. The
        # in-process check above stays for the friendlier message.
        # _run resolves and restricts the target to a direct timestamped
        # child of this server's derived history root — inside the lock,
        # so validation and removal see the same directory state.
        from engram import dream_runtime
        try:
            with dream_runtime.task_lock(_root(request).parent, timeout=0.5):
                run = _run(request, run_id)
                shutil.rmtree(run)
                # drop this backup's drill-view cache too — it would
                # otherwise linger as an orphan under history-view/
                shutil.rmtree(
                    _root(request).parent / "history-view" / run_id,
                    ignore_errors=True)
                last, saved = _last_recorded_at(_root(request).parent)
        except TimeoutError:
            raise HTTPException(
                409, "wait for the running Dream to finish") from None
        if last:
            # Preserve the last successful run time even if its backup
            # is removed — and preserve the engine-written fields
            # (archive/package/task_type) unless they pointed at the
            # backup we just deleted.
            from engram.paths import atomic_write_text
            doc = dict(saved)
            doc["recorded_at"] = last
            if doc.get("archive") == run_id:
                doc.pop("archive", None)
                doc.pop("package", None)
            atomic_write_text(_root(request).parent / "dream-last-run.json",
                              json.dumps(doc, ensure_ascii=False))
    return {"deleted": run_id}


@router.get("/{run_id}/file/{name:path}")
def download(request: Request, run_id: str, name: str):
    run = _run(request, run_id)
    path = _file(run, name)
    return FileResponse(path, filename=path.name)


@router.get("/{run_id}/drill/{memory_id}")
def historical_drill(request: Request, run_id: str, memory_id: str):
    run = _run(request, run_id)
    ledger = run / "ledger"
    # P0: viewing history must not grow caches inside the frozen backup —
    # similar-view state lands in a dedicated scratch dir under the live
    # derived root instead (PLAN-deepdream §数据与执行边界 6).
    scratch = _root(request).parent / "history-view" / run_id
    snapshots = Snapshots(ledger, derived_root=scratch)
    try:
        with snapshots.lease() as snap:
            result = drill(snap, memory_id, ledger)
        if result is None:
            raise HTTPException(404, "memory not present in this snapshot")
        return result
    finally:
        snapshots.close()
