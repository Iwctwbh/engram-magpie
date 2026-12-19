"""Attach the persisted run flow to a live job state for the UI.

Read-only: this projects manifest timing/counters beside the Web job's
live state without changing run state.  The counter normalizer itself
lives in :mod:`engram_web.core.run_records`.
"""
import os
from datetime import datetime

from engram import dream_runtime

from .run_records import manifest_stats, stats_aliases


def attach_flow(state, derived, task_type):
    status = state.get("status")
    requested_resume = state.get("resume_run_id")
    run_id = state.get("run_id")

    # A continuation reuses the old run directory.  Prefer the explicit
    # resume id even when an older Web job shape did not copy it to run_id;
    # it is only usable after begin_resume_attempt has recorded this
    # continuation.  Before that point the directory still describes the
    # previous terminal run and must not be shown as the current job.
    if requested_resume:
        if run_id not in (None, requested_resume):
            return state
        run_id = requested_resume

    runs_root = dream_runtime.runs_dir(derived)
    try:
        resolved_root = runs_root.resolve()
    except OSError:
        return state

    def load_doc(candidate_id):
        """Load one run only when its id/path and task type are valid."""
        if not isinstance(candidate_id, str) or not candidate_id:
            return None
        # Run ids are generated as a single path component.  Rejecting path
        # syntax here keeps a Web state value from escaping the run root.
        if candidate_id in (".", "..") or any(
                char in candidate_id for char in ("/", "\\", ":")):
            return None
        run_dir = (runs_root / candidate_id).resolve()
        try:
            if run_dir.parent != resolved_root:
                return None
        except OSError:
            return None
        doc = dream_runtime.RunManifest(run_dir).load()
        if not isinstance(doc, dict) or not doc:
            return None
        if doc.get("run_id", candidate_id) != candidate_id:
            return None
        # Legacy manifests omitted task_type and were Dream runs; an
        # explicit value must still match the caller's task.
        if doc.get("task_type", "dream") != task_type:
            return None
        return doc

    def at_or_after(value, boundary):
        if not isinstance(value, str) or not isinstance(boundary, str):
            return False
        try:
            return datetime.fromisoformat(value) >= datetime.fromisoformat(
                boundary)
        except (TypeError, ValueError):
            return False

    def current_attempt(doc):
        attempts = [item for item in (doc.get("resume_attempts") or [])
                    if isinstance(item, dict)]
        if attempts:
            return attempts[-1]
        attempt = doc.get("resume_attempt")
        return attempt if isinstance(attempt, dict) else None

    def matches_resume_attempt(doc):
        attempt = current_attempt(doc)
        if attempt is None:
            return False
        wanted = state.get("resume_attempt")
        if isinstance(wanted, dict):
            wanted = wanted.get("attempt")
        if wanted is not None and attempt.get("attempt") != wanted:
            return False
        # begin_resume_attempt timestamps the attempt after the Web job
        # state is created.  An older terminal attempt is therefore not a
        # valid binding for this request.
        if not at_or_after(attempt.get("started_at"),
                           state.get("started_at")):
            return False
        if attempt.get("run_id") not in (None, run_id):
            return False
        if status == "running":
            if attempt.get("status") == "running":
                return True
            # DreamJob keeps the Web job live while it refreshes the graph
            # after the engine has finished a continuation.  The durable
            # resume attempt is terminal by then, but the explicit
            # graph-refresh stage is still part of this job's flow.
            graph_refresh = status == "graph-refreshing" or \
                state.get("stage") == "graph_refresh"
            return graph_refresh and attempt.get("status") in {
                "complete", "backup-failed", "failed", "cancelled"
            }
        return attempt.get("status") in {
            "running", "complete", "backup-failed", "failed", "cancelled"
        }

    doc = load_doc(run_id) if run_id else None
    if run_id:
        # An explicit continuation id is authoritative, but its current
        # attempt is still required.  Never fall through to the newest
        # unrelated run when this validation fails.
        if doc is None:
            return state
        if requested_resume:
            if not matches_resume_attempt(doc):
                return state
        elif status not in (None, "idle", "complete", "backup-failed"):
            # New runs are selected by their creation timestamp and process
            # owner.  The graph refresh job is an explicit post-publish read
            # operation whose run id is already known, so it is allowed to
            # reuse the completed manifest.
            graph_refresh = status == "graph-refreshing" or \
                state.get("stage") == "graph_refresh"
            if not graph_refresh:
                if not at_or_after(doc.get("started_at"),
                                   state.get("started_at")):
                    return state
                host = doc.get("host")
                if not isinstance(host, dict) or host.get("pid") != os.getpid():
                    return state
    else:
        records = [r for r in dream_runtime.list_runs(derived)
                   if isinstance(r, dict) and r.get("task_type") == task_type]
        for rec in records:
            candidate_id = rec.get("run_id")
            candidate_doc = load_doc(candidate_id)
            if candidate_doc is None:
                continue
            if status != "idle":
                # Never attach an earlier run to a new/failed lock attempt.
                if not at_or_after(candidate_doc.get("started_at"),
                                   state.get("started_at")):
                    continue
                host = candidate_doc.get("host")
                if not isinstance(host, dict) or host.get("pid") != os.getpid():
                    continue
            run_id, doc = candidate_id, candidate_doc
            break
        else:
            return state
    if doc:
        flow = {key: doc.get(key) for key in (
            "run_id", "mode", "status", "started_at", "ended_at",
            "stages", "input", "progress", "ai", "rsi", "candidate",
            "gates", "publish", "archive", "resume", "error",
            "versions", "diff", "report", "resumed", "resume_attempt",
            "resume_attempts", "graph_refresh")}
        # During the tiny begin-resume transition the attempt can be recorded
        # before the manifest status field is changed from its old terminal
        # value.  Project the durable attempt state so the card remains live.
        if requested_resume and status == "running":
            attempt = current_attempt(doc)
            graph_refresh = state.get("stage") == "graph_refresh"
            if attempt and (attempt.get("status") == "running" or
                            (graph_refresh and attempt.get("status") in {
                                "complete", "backup-failed", "failed",
                                "cancelled"})):
                flow["status"] = "running"
                flow["ended_at"] = None
        flow.update(stats_aliases(manifest_stats(doc)))
        state["flow"] = flow
        state.update(stats_aliases(flow["stats"]))
    return state
