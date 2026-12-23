"""One background DeepDream job per server; derived artifacts + the
engine's receipt path only.

The job is the Web's single-flight wrapper around the same engine the
CLI uses (P3: API 复用任务服务). Cancellation happens at stage
boundaries — the engine's progress callback raises ``CancelRequested``
between phases, so a cancel can never land mid-publish: the run ends
before the receipt/pointer step or completes it (never half).
Restart persistence: the run manifests under <derived>/runs are the
durable state; ``get()`` merges the live thread (if any) with the
newest on-disk record so a restarted server shows real status.

DeepDream-specific beyond :class:`engram_web.core.jobs.BaseJob`: the
stage-boundary cancel protocol, mode validation, and the post-cancel
manifest correction.
"""
from __future__ import annotations

from threading import Event
from uuid import uuid4

from engram import deepdream, dream_runtime

from .jobs import BaseJob


class CancelRequested(Exception):
    pass


class DeepDreamJob(BaseJob):
    MODES = ("audit-only", "consolidate")

    task = "deepdream"
    # The engine re-reports stages verbatim; every callback is a real
    # sample, so steps keep duplicates and stage_since moves each call.
    dedup_steps = False
    stage_since_on_change = False

    def __init__(self, ledger, derived, snapshots=None):
        super().__init__(ledger, derived)
        self.snapshots = snapshots
        self._cancel = Event()

    def _now(self) -> str:
        from datetime import UTC, datetime
        return datetime.now(UTC).isoformat(timespec="seconds")

    def start(self, mode: str = "audit-only", as_of: str | None = None,
              ai_config=None, backend=None,
              resume_run_id: str | None = None):
        if mode not in self.MODES:
            raise ValueError(f"unknown deepdream mode {mode!r}")
        state = {"id": uuid4().hex, "status": "running",
                 "mode": mode, "stage": "verify", "progress": 0,
                 "steps": [], "started_at": self._now(),
                 "resume_run_id": resume_run_id}
        return self._launch(state, (mode, as_of, ai_config, backend,
                                    resume_run_id))

    def _before_launch(self):
        self._cancel.clear()

    def cancel(self):
        """Request cancellation; honored at the next stage boundary."""
        with self.lock:
            running = self.state["status"] == "running"
        if running:
            self._cancel.set()
        return {"cancel_requested": running}

    def _before_progress(self, stage):
        if self._cancel.is_set():
            raise CancelRequested(
                f"cancel requested at stage {stage!r}")

    def _run(self, mode, as_of, ai_config=None, backend=None,
             resume_run_id: str | None = None):
        try:
            kwargs = {
                "derived": self.derived,
                "as_of": as_of,
                "progress": self._progress,
                "backend": backend,
                "ai_config": ai_config,
                "stop_ai": self._stop_ai.is_set,
            }
            if resume_run_id is not None:
                kwargs["resume_run_id"] = resume_run_id
            if mode == "audit-only":
                # Audit-only has no publish/resume path, but retaining the
                # requested id in the job state makes a rejected request
                # auditable and lets future engine versions opt in safely.
                if resume_run_id is not None:
                    raise ValueError(
                        "audit-only runs cannot continue a consolidation")
                result = deepdream.run_audit(
                    self.ledger, derived=self.derived, as_of=as_of,
                    progress=self._progress, backend=backend)
            else:
                result = deepdream.run_consolidate(self.ledger, **kwargs)
            if self.snapshots and result.get("status") not in ("failed", "outdated", "cancelled"):
                from .topic_report import publish

                self.snapshots.refresh()
                with self.snapshots.lease() as snap:
                    result["work"] = publish(snap, self.derived, audit=True, run_id=result.get("run_id"))
            with self.lock:
                if result.get("status") == "backup-failed":
                    self.state.update(
                        status="backup-failed", stage="archive",
                        progress=95, result=result,
                        error="已发布，备份失败 — 可补归档")
                elif result.get("status") == "outdated":
                    self.state.update(
                        status="outdated", stage="publish", progress=90,
                        result=result,
                        error="输入在运行期间变化：候选已保留未发布，请重跑")
                elif result.get("status") == "failed":
                    # engine hard-failed (verify problems) and returned
                    # instead of raising — that is a FAILED job, never
                    # a disguised success (H2); the report is kept
                    self.state.update(
                        status="failed", stage="verify", progress=100,
                        result=result,
                        error="硬失败：账本校验未通过 — 未发布任何内容，"
                              "报告已保留")
                else:
                    self.state.update(status="complete", stage="complete",
                                      progress=100, result=result)
                self._absorb_result(result, resume_run_id)
        except CancelRequested as exc:
            self._mark_cancelled(str(exc))
        except TimeoutError as exc:
            with self.lock:
                self.state.update(
                    status="failed", ended_at=self._now(),
                    error=("任务锁超时"
                           f" ({exc}) — 通常是另一个整理任务正在运行；"
                           "若并非如此，请以异常详情为准"))
        except Exception as exc:  # noqa: BLE001 — job boundary: any
            # engine failure surfaces as job state, never a dead thread
            with self.lock:
                self.state.update(status="failed", ended_at=self._now(),
                                  error=str(exc))

    def _mark_cancelled(self, reason: str):
        with self.lock:
            self.state.update(status="cancelled", ended_at=self._now(),
                              error=reason)
            if not self.state.get("run_id"):
                self.state["run_id"] = self._discover_run_id()
            run_id = self.state.get("run_id")
        self._correct_manifest_cancel(run_id, True)

    def _discover_run_id(self) -> str | None:
        """The engine raised before returning, so the run id must be
        discovered from disk. The engine's exception handler already
        marked the manifest failed (it only sees an exception), so
        accept live OR just-failed deepdream runs — single-flight +
        task lock make the newest one ours."""
        try:
            for rec in dream_runtime.list_runs(self.derived):
                if (rec["task_type"] == "deepdream"
                        and rec["status"] in (*dream_runtime.LIVE_STATES,
                                              dream_runtime.STATUS_FAILED)):
                    return rec["run_id"]
        except OSError:
            pass
        return None

    def _correct_manifest_cancel(self, run_id: str | None,
                                 cancelled: bool):
        """Post-correct the run manifest so the durable record says
        cancelled (the engine only sees an exception).

        Never rewrites a PUBLISHED run: if the COMMITTED mark exists the
        pointer flipped and the receipt is in, so the engine's record
        (complete / backup-failed) is the honest one and must stand —
        a cancelled marker there has no recovery path (H1)."""
        if not run_id:
            return
        try:
            run_dir = (dream_runtime.runs_dir(self.derived) / str(run_id))
            if dream_runtime.committed(run_dir) is not None:
                return
            manifest = dream_runtime.RunManifest(run_dir)
            doc = manifest.load()
            if doc and doc.get("status") == dream_runtime.STATUS_FAILED:
                manifest.set_status(
                    dream_runtime.STATUS_CANCELLED
                    if cancelled else dream_runtime.STATUS_FAILED,
                    ended_at=dream_runtime.now_iso())
        except OSError:
            pass

    def _before_close(self):
        with self.lock:
            running = self.state.get("status") == "running"
        if running:
            self._cancel.set()
