"""One background Dream job per server; only derived artifacts are written.

P0: the engine serializes cross-process through dream_runtime's task
lock, so this class is the in-process single-flight wrapper plus the
Web-visible state projection. A second process holding the task lock
surfaces as a failed job with an explicit reason; a published run whose
archive failed surfaces as ``backup-failed`` — "已发布，备份失败", never
a disguised full success.

Dream-specific beyond :class:`engram_web.core.jobs.BaseJob`: ownership
of the shared snapshot generation, the read-side graph refresh for an
already-published package, and its retry surface.
"""
from copy import deepcopy
from pathlib import Path
from threading import Thread
from uuid import uuid4

from engram import dream, dream_runtime
from engram.package import package_state

from .jobs import BaseJob
from .run_ids import valid_run_id as _valid_dream_run


class DreamJob(BaseJob):
    task = "dream"
    busy_states = frozenset({"running", "graph-refreshing"})

    def __init__(self, ledger, derived, snapshots=None):
        super().__init__(ledger, derived)
        # The Dream engine owns the package transaction.  The Web job owns
        # the read-side generation, so it can verify and refresh the graph
        # after the package pointer is committed without coupling the engine
        # to the service layer.
        self._owns_snapshots = snapshots is None
        if snapshots is None:
            # Keep the small direct-job API useful in tests/CLI adapters;
            # the FastAPI app passes its shared generation explicitly.
            from .snapshot import Snapshots
            snapshots = Snapshots(ledger, derived_root=derived)
        self.snapshots = snapshots

    def _now(self):
        return dream_runtime.now_iso()

    def _augment_last_run(self, out):
        run_id = out.get("run_id")
        if run_id:
            doc = dream_runtime.RunManifest(
                dream_runtime.runs_dir(self.derived) / run_id).load()
            if isinstance(doc.get("graph_refresh"), dict):
                out["graph_refresh"] = doc["graph_refresh"]
        return out

    def start(self, backend=None, ai_config=None, force_rejudge: bool = False,
              resume_run_id: str | None = None):
        state = {"id": uuid4().hex, "status": "running",
                 "stage": "replay", "progress": 0, "steps": [],
                 "started_at": dream_runtime.now_iso(),
                 # A continuation already has a durable run id.
                 # Binding it before the worker starts lets the UI
                 # attach to the old manifest immediately.
                 "run_id": resume_run_id,
                 "resume_run_id": resume_run_id,
                 "stage_since": dream_runtime.now_iso()}
        return self._launch(state, (backend, ai_config, force_rejudge,
                                    resume_run_id))

    def _write_manifest_graph_stage(self, run_id: str, *, started_at: str,
                                    status: str, ended_at: str | None = None,
                                    detail: dict | None = None,
                                    error: str | None = None) -> None:
        """Persist the Web-only graph refresh stage beside the run.

        Single writer for the in-progress marker (status="running") and
        the terminal record.  Dream has already committed its package
        before this is called: a failed read-side refresh therefore
        remains a retryable presentation failure and never turns a
        published run into an AI failure.
        """
        run_dir = dream_runtime.runs_dir(self.derived) / run_id
        manifest = dream_runtime.RunManifest(run_dir)
        doc = manifest.load()
        stages = [s for s in doc.get("stages", [])
                  if s.get("name") != "graph_refresh"]
        record = {"name": "graph_refresh", "started_at": started_at}
        if ended_at is not None:
            record["ended_at"] = ended_at
        record["status"] = status
        if detail:
            record["detail"] = detail
        if error:
            record["error"] = error
        stages.append(record)
        if status == "running":
            update = {"progress": {"stage": "graph_refresh", "percent": 98},
                      "graph_refresh": {"status": "running",
                                        "started_at": started_at}}
        else:
            refresh = {"status": "ok" if status == "ok" else "failed",
                       "started_at": started_at, "ended_at": ended_at}
            if detail:
                refresh.update(detail)
            if error:
                refresh["error"] = error
            update = {"graph_refresh": refresh}
        manifest.update(stages=stages, **update)

    def _validate_graph_run(self, run_id: str):
        """Resolve a published Dream run without accepting path traversal."""
        if not isinstance(run_id, str) or not _valid_dream_run(run_id, task="dream"):
            raise ValueError("invalid Dream run id for graph refresh")
        root = dream_runtime.runs_dir(self.derived).resolve()
        run_dir = (root / run_id).resolve()
        if run_dir.parent != root or not run_dir.is_dir():
            raise ValueError("Dream run for graph refresh was not found")
        manifest = dream_runtime.RunManifest(run_dir)
        doc = manifest.load()
        if doc.get("task_type", "dream") != "dream":
            raise ValueError("graph refresh target is not a Dream run")
        if doc.get("status") not in {
                dream_runtime.STATUS_COMPLETE,
                dream_runtime.STATUS_BACKUP_FAILED,
                dream_runtime.STATUS_PUBLISHED,
                dream_runtime.STATUS_ARCHIVING,
        }:
            raise ValueError(
                f"Dream run status {doc.get('status')!r} is not published")
        committed = dream_runtime.committed(run_dir)
        if committed is None:
            raise ValueError("Dream run has no publication commit marker")
        publish = doc.get("publish") or {}
        expected = Path(str(publish.get("package", ""))).stem
        if not expected:
            expected = (doc.get("candidate") or {}).get("package")
        if not isinstance(expected, str) or not expected.startswith("baseline-"):
            raise ValueError("Dream run has no published package identity")
        marked = Path(str(committed.get("package", ""))).stem
        if marked and marked != expected:
            raise ValueError("Dream publication marker does not match its manifest")
        return run_dir, doc, expected

    def _refresh_published_graph(self, run_id: str) -> dict:
        """Refresh and validate the read-side graph for a published package."""
        started = dream_runtime.now_iso()
        # Keep the engine's historical `steps` list stable for API clients;
        # the persisted manifest stage below is the authoritative flow entry
        # for this Web-only read-side operation.
        self._progress("graph_refresh", 98, record_step=False)
        validated = False
        try:
            _run_dir, _doc, expected_package = self._validate_graph_run(run_id)
            validated = True
            self._write_manifest_graph_stage(
                run_id, started_at=started, status="running")
            if self.snapshots is None:
                raise RuntimeError("graph refresh is unavailable")
            # This is deliberately a read-side refresh.  The ledger
            # fingerprint may remain unchanged because Dream writes only
            # derived artifacts; package_state still validates the pointer,
            # package digest, schema, and semantic member freshness.
            live_snap = self.snapshots.refresh()
            snap = self.snapshots.acquire(live_snap)
            try:
                pkg, status, reason = package_state(
                    Path(self.ledger), self.derived, snap)
                work = None
                if status == "fresh" and isinstance(pkg, dict) and pkg.get("id") == expected_package:
                    from .topic_report import publish

                    work = publish(snap, self.derived, run_id=run_id)
            finally:
                self.snapshots.release(snap)
            if status != "fresh" or not isinstance(pkg, dict):
                raise RuntimeError(
                    f"published package is {status}: {reason or 'unavailable'}")
            if pkg.get("id") != expected_package:
                raise RuntimeError(
                    "current package does not match the published Dream run")
            ended = dream_runtime.now_iso()
            detail = {
                "package": pkg.get("id"),
                "content_digest": pkg.get("content_digest"),
                "package_status": status,
                "snapshot_fingerprint": snap.fingerprint,
                "work": work,
            }
            self._write_manifest_graph_stage(
                run_id, started_at=started, status="ok", ended_at=ended,
                detail=detail)
            return {"status": "ok", **detail,
                    "started_at": started, "ended_at": ended}
        except Exception as exc:  # noqa: BLE001 — retryable read-side step
            ended = dream_runtime.now_iso()
            record_error = str(exc)
            if validated:
                try:
                    self._write_manifest_graph_stage(
                        run_id, started_at=started, status="failed",
                        ended_at=ended, error=record_error)
                except Exception as persist_exc:  # noqa: BLE001
                    record_error += f" (记录图谱阶段失败：{persist_exc})"
            return {"status": "failed", "error": record_error,
                    "started_at": started, "ended_at": ended}

    def retry_graph(self, run_id: str | None = None):
        """Retry only the published package's graph refresh.

        No Dream engine call is made here, so a transient read-side failure
        cannot make the user pay for semantic adjudication again.
        """
        with self.lock:
            if self.state["status"] in self.busy_states:
                return deepcopy(self.state)
            target = run_id or self.state.get("run_id")
            if not target:
                records = [r for r in dream_runtime.list_runs(self.derived)
                           if r.get("task_type") == "dream"]
                target = records[0].get("run_id") if records else None
            if not isinstance(target, str) or not _valid_dream_run(target, task="dream"):
                raise ValueError("no published Dream run is available")
            self._validate_graph_run(target)
            self.state = {"id": uuid4().hex, "status": "graph-refreshing",
                          "stage": "graph_refresh", "progress": 98,
                          "steps": ["graph_refresh"], "run_id": target,
                          "started_at": dream_runtime.now_iso(),
                          "stage_since": dream_runtime.now_iso()}
            self.thread = Thread(target=self._retry_graph,
                                 args=(target,), daemon=True)
            self.thread.start()
            return deepcopy(self.state)

    def _retry_graph(self, run_id: str) -> None:
        result = self._refresh_published_graph(run_id)
        with self.lock:
            if result["status"] == "ok":
                self.state.update(status="complete", stage="complete",
                                  progress=100, graph_refresh=result)
            else:
                self.state.update(status="graph-refresh-failed",
                                  stage="graph_refresh", progress=98,
                                  graph_refresh=result,
                                  error=("Dream 已发布，但图谱刷新失败；"
                                         "可重试图谱刷新：" + result["error"]))
            self.state["ended_at"] = dream_runtime.now_iso()

    def _run(self, backend=None, ai_config=None, force_rejudge=False,
             resume_run_id: str | None = None):
        try:
            kwargs = {
                "derived": self.derived,
                "progress": self._progress,
                "backend": backend,
                "ai_config": ai_config,
                "stop_ai": self._stop_ai.is_set,
                "force_rejudge": force_rejudge,
            }
            if resume_run_id is not None:
                kwargs["resume_run_id"] = resume_run_id
            result = dream.run(self.ledger, **kwargs)
            run_id = result.get("run_id")
            graph_refresh = self._refresh_published_graph(run_id) \
                if isinstance(run_id, str) else {
                    "status": "failed", "error": "Dream 没有返回 run_id"}
            result["graph_refresh"] = graph_refresh
            with self.lock:
                self.state["run_id"] = run_id
                self.state["resume_run_id"] = result.get(
                    "resume_run_id", resume_run_id)
                self.state["graph_refresh"] = graph_refresh
                if graph_refresh.get("status") == "failed" and \
                        result.get("status") != "backup-failed":
                    self.state.update(
                        status="graph-refresh-failed", stage="graph_refresh",
                        progress=98, result=result,
                        error=("Dream 已发布，但图谱刷新失败；可重试图谱刷新："
                               + graph_refresh.get("error", "unknown error")))
                elif result.get("status") == "backup-failed":
                    # published OK, archive failed — distinct terminal
                    # state, retryable by re-archiving (P0 reporting)
                    self.state.update(
                        status="backup-failed", stage="archive",
                        progress=95, result=result, error=(
                            "published, but the backup archive failed —"
                            " see the run manifest"))
                else:
                    self.state.update(status="complete", stage="complete",
                                      progress=100, result=result)
                self._absorb_result(result, resume_run_id)
        except TimeoutError as exc:
            with self.lock:
                self.state.update(
                    status="failed", error=(
                        "dream task lock timeout"
                        f" ({exc}) — usually another dream task holds"
                        " the lock; otherwise the exception carries the"
                        " real timeout source"))
        except Exception as exc:  # noqa: BLE001 — job boundary: any
            # engine failure surfaces as job state, never a dead thread
            with self.lock:
                self.state.update(status="failed", error=str(exc))

    def _after_close(self):
        if self._owns_snapshots:
            self.snapshots.close()
