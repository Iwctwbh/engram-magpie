"""BaseJob: the in-process single-flight wrapper shared by the Web's
Dream and DeepDream jobs.

P0: the engine serializes cross-process through dream_runtime's task
lock, so each job is the single in-process wrapper plus the Web-visible
state projection. Everything the two tasks project the same way —
``get``/``stop_ai``/launch/progress/close — lives here; the tasks keep
only their real differences (Dream's graph refresh vs DeepDream's
cancel protocol, timestamp precision, terminal-state mapping).
"""
from copy import deepcopy
from threading import Event, Lock, Thread

from engram import dream_runtime
from engram.paths import job_config

from .run_flow import attach_flow


class BaseJob:
    task = ""                 # task_type + attach_flow surface name
    busy_states = frozenset({"running"})
    dedup_steps = True        # drop consecutive duplicate step entries
    stage_since_on_change = True

    def __init__(self, ledger, derived):
        self.ledger, self.derived = ledger, derived
        self.lock = Lock()
        self.thread = None
        self._stop_ai = Event()
        self.state = {"status": "idle", "stage": "idle", "progress": 0}

    def _now(self) -> str:
        """Job clock; subclasses pin the precision they already expose."""
        raise NotImplementedError

    # -- read side -----------------------------------------------------
    def get(self):
        with self.lock:
            state = deepcopy(self.state)
        if state["status"] == "running":
            if self._stop_ai.is_set():
                state["ai_stop_requested"] = True
            return attach_flow(state, self.derived, self.task)
        # durable truth: the newest run manifest survives server
        # restarts — present it as the last known state
        last = self._last_run_summary()
        if last is not None:
            state["last_run"] = last
        return attach_flow(state, self.derived, self.task)

    def _last_run_summary(self):
        try:
            runs = [r for r in dream_runtime.list_runs(self.derived)
                    if r["task_type"] == self.task]
            if not runs:
                return None
            from .resume import annotate_run
            out = annotate_run(self.ledger, self.derived, runs[0],
                               task_type=self.task)
            return self._augment_last_run(out)
        except OSError:
            return None

    def _augment_last_run(self, summary):
        """Hook: task-specific enrichment of the restart summary."""
        return summary

    # -- control -------------------------------------------------------
    def stop_ai(self):
        """Soft stop: no further model calls; the run still completes.

        Distinct from a hard cancel (which fails the run and publishes
        nothing): this only halts future token spend."""
        with self.lock:
            running = self.state["status"] == "running"
        if running:
            self._stop_ai.set()
        return {"stop_ai_requested": running}

    config_path = None

    def _run_for_ledger(self, *args):
        with job_config(self.config_path):
            self._run(*args)

    def _launch(self, state, args):
        """Single-flight start: refuse while busy, swap state, spawn."""
        with self.lock:
            if self.state["status"] in self.busy_states:
                return deepcopy(self.state)
            self._before_launch()
            self._stop_ai.clear()
            self.state = state
            self.thread = Thread(target=self._run_for_ledger, args=args, daemon=True)
            self.thread.start()
            return deepcopy(self.state)

    def _before_launch(self):
        """Hook: clear task-specific control events before relaunch."""

    # -- progress ------------------------------------------------------
    def _progress(self, stage, percent, *, record_step=True):
        with self.lock:
            self._before_progress(stage)
            now = self._now()
            if not self.stage_since_on_change or \
                    self.state.get("stage") != stage:
                self.state["stage_since"] = now
            self.state.update(stage=stage, progress=percent)
            if record_step and (not self.dedup_steps or
                                not self.state["steps"] or
                                self.state["steps"][-1] != stage):
                self.state["steps"].append(stage)

    def _before_progress(self, stage):
        """Hook: task-specific checks inside the progress lock."""

    # -- result absorption ----------------------------------------------
    def _absorb_result(self, result, resume_run_id=None):
        """Shared ``_run`` tail: run identity, stats/metrics, ended_at."""
        self.state["run_id"] = result.get("run_id")
        self.state["resume_run_id"] = result.get(
            "resume_run_id", resume_run_id)
        for key in ("stats", "metrics"):
            if result.get(key) is not None:
                self.state[key] = result[key]
        self.state["ended_at"] = self._now()

    # -- shutdown -------------------------------------------------------
    def close(self, timeout: float = 10.0):
        """Bounded graceful stop.  Past the timeout the daemon thread is
        left to process exit; the next task's recovery pass finishes or
        fails whatever it left mid-flight (P0) — shutdown never blocks."""
        if self.thread:
            self._before_close()
            self.thread.join(timeout)
        self._after_close()

    def _before_close(self):
        """Hook: request cooperation (e.g. set cancel) before joining."""

    def _after_close(self):
        """Hook: release task-owned resources after joining."""
