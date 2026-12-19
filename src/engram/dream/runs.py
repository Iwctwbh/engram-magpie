"""Run orchestration: Dream v1 ``run`` and the DeepDream run modes.

Both engines ride the shared ``runtime`` contract (task lock, frozen input,
manifest status machine, commit marks, archive from the frozen set); the AI
enhancement is lazily imported from ``ai_enhance`` per call site.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from .. import paths
from .. import paths as paths_mod
from . import audit as _audit
from . import publish_recovery as _publish_recovery
from . import runtime
from .audit import (
    AUDIT_VERSION,
    _build_report,
    _resolve_as_of,
    _write_report_files,
    diff_baselines,
)
from .candidate import build_candidate
from .publish import publish_package
from .publish_recovery import (
    _receipt_event,
    _receipt_for_run,
    recover_pending_deepdream,
)
from .render import render_memory_md

# -------------------------------------------------------- orchestration

class _ManifestProgress:
    """Bridge dream's (stage, percent) reports into the run manifest.

    Every stage transition closes the previous stage record with its
    timing, so a crash mid-stage still leaves the started_at + the
    manifest's last-known stage on disk."""

    def __init__(self, report, manifest):
        self._report = report
        self._manifest = manifest
        self._current: str | None = None
        self._started: str | None = None

    def __call__(self, stage: str, percent: float) -> None:
        # A stage can report several checkpoints while one long operation
        # (most notably an AI request) is in flight.  Keep the first
        # timestamp for that stage; closing and reopening on every callback
        # made the UI show only the final checkpoint's short interval.
        if self._current != stage:
            self._close()
            self._started = runtime.now_iso()
            self._current = stage
            doc = self._manifest.load()
            stages = [s for s in doc.get("stages", [])
                      if s.get("name") != stage]
            stages.append({"name": stage, "started_at": self._started,
                           "ended_at": None, "status": "running"})
            self._manifest.update(
                stages=stages,
                progress={"stage": stage, "percent": percent})
        else:
            self._manifest.update(progress={"stage": stage,
                                            "percent": percent})
        self._report(stage, percent)

    def _close(self, status: str = "ok", error: str | None = None) -> None:
        if self._current is None:
            return
        doc = self._manifest.load()
        stages = [s for s in doc.get("stages", [])
                  if s.get("name") != self._current]
        rec = {"name": self._current, "started_at": self._started,
               "ended_at": runtime.now_iso(), "status": status}
        if error:
            rec["error"] = error
        stages.append(rec)
        self._manifest.update(stages=stages)
        self._current = None
        self._started = None

    def fail(self, error: str) -> None:
        self._close("failed", error)

    def finish(self) -> None:
        """Close the current stage as ok (end-of-run transition)."""
        self._close()


def _strategy_of(ai_config):
    """Strategy binding for resume compatibility checks (None when AI off)."""
    if ai_config is None:
        return None
    from .ai_enhance import strategy_of
    return strategy_of(ai_config)


def _begin_run(ledger_dir: Path, droot: Path, *, task_type: str, mode: str,
               engine: str, label: str, resume_run_id, strategy,
               versions: dict | None = None, as_of: str | None = None):
    """Shared run head: under the task lock, resume-or-start with the
    AI-enabled-resume guard and resume-attempt bookkeeping. Returns
    ``(manifest, frozen, meta_or_info, resumed)``."""
    resumed = resume_run_id is not None
    if resumed:
        kwargs = {"strategy": strategy}
        if as_of is not None:
            kwargs["as_of"] = as_of
        manifest, frozen, resume_meta = runtime.load_resumable_run(
            ledger_dir, droot, resume_run_id, task_type=task_type,
            mode=mode, **kwargs)
        prior_ai = manifest.load().get("ai") or {}
        if strategy is None and prior_ai.get("status") not in {
                None, "disabled", "no-candidates"}:
            raise ValueError(
                f"resuming an AI-enabled {label} run requires ai_config")
        resume_attempt = runtime.begin_resume_attempt(
            manifest, reason=f"continue same {label} run")
        manifest.set_status(runtime.STATUS_RUNNING, ended_at=None,
                            resumed=True, resume_attempt=resume_attempt)
        return manifest, frozen, resume_meta, True
    start_kwargs = {"versions": versions} if versions else {}
    manifest, frozen = runtime.start_run(
        ledger_dir, droot, task_type=task_type, mode=mode, engine=engine,
        **start_kwargs)
    return manifest, frozen, {"run_id": manifest.load()["run_id"]}, False


def _collect_adjudication_extras(manifest, artifact_dir: Path) -> dict:
    """Verified AI artifacts archived beside the package (both engines)."""
    extras = {}
    for artifact_id in (manifest.load().get("ai") or {}).get("artifacts", []):
        candidate = artifact_dir / f"{artifact_id}.json"
        if candidate.is_file():
            extras[f"adjudications/{candidate.name}"] = candidate
    return extras


def _finalize_run_archive(*, manifest, frozen, droot: Path, pkg: dict,
                          package_path: Path, memory_path: str,
                          current_path: str, l2_path, run_id: str,
                          task_type: str, extra_files: dict, provenance,
                          resumed: bool, last_run_extra: dict | None = None,
                          archive_kwargs: dict | None = None):
    """Shared run tail (dream + deepdream): consistent archive from the
    frozen set, the complete/backup-failed status machine with resume
    bookkeeping, and the dream-last-run.json convenience pointer."""
    try:
        archive = runtime.archive_run(
            frozen, droot, pkg, Path(package_path), Path(memory_path),
            Path(current_path), l2_path, run_id=run_id, task_type=task_type,
            extra_files=extra_files, provenance=provenance,
            **(archive_kwargs or {}))
        runtime.mark_archived(manifest.run_dir, archive)
        manifest.set_status(
            runtime.STATUS_COMPLETE, ended_at=runtime.now_iso(),
            archive={"status": "ok", "path": str(archive), "error": None})
        last_run = {"recorded_at": json.loads(
            (archive / "manifest.json")
            .read_text(encoding="utf-8"))["recorded_at"],
            "archive": archive.name, "package": pkg["id"]}
        if last_run_extra:
            last_run.update(last_run_extra)
        paths.atomic_write_text(droot / "dream-last-run.json",
                                json.dumps(last_run))
        status = runtime.STATUS_COMPLETE
        if resumed:
            runtime.finish_resume_attempt(
                manifest, status=runtime.STATUS_COMPLETE)
    except Exception as exc:  # noqa: BLE001 — boundary: any archive failure
        # becomes backup-failed, never a disguised full success (PLAN §发布)
        manifest.set_status(
            runtime.STATUS_BACKUP_FAILED, ended_at=runtime.now_iso(),
            archive={"status": "failed", "path": None, "error": str(exc)})
        status = runtime.STATUS_BACKUP_FAILED
        archive = None
        if resumed:
            runtime.finish_resume_attempt(
                manifest, status=runtime.STATUS_BACKUP_FAILED, error=str(exc))
    return archive, status


def run(ledger_dir: Path, backend: str | None = None,
        derived: str | Path | None = None, progress=None, ai_config=None,
        stop_ai=None, force_rejudge: bool = False,
        resume_run_id: str | None = None) -> dict:
    """One Dream run under the shared P0 run contract.

    Freeze → (recover stale runs) → build candidate → publish with a
    commit mark → archive from the frozen set. Package content for a
    quiet ledger is identical to the pre-P0 pipeline; the differences
    are all around it: serialization, crash recovery, and honest
    backup-failure reporting."""
    report = progress or (lambda stage, percent: None)
    ledger_dir = Path(ledger_dir)
    droot = paths.derived_root(ledger_dir, derived)

    with runtime.task_lock(droot):
        resumed = resume_run_id is not None
        strategy = None
        if resumed and ai_config is not None:
            strategy = _strategy_of(ai_config)
        manifest, frozen, resume_meta, resumed = _begin_run(
            ledger_dir, droot, task_type="dream", mode="consolidate",
            engine="engram.dream.run", label="Dream",
            resume_run_id=resume_run_id, strategy=strategy)
        run_id = resume_meta["run_id"]
        bridge = _ManifestProgress(report, manifest)
        archive: Path | None = None
        status = runtime.STATUS_RUNNING
        try:
            recovered = runtime.recover_pending_runs(droot, exclude_run_id=run_id)
            if recovered:
                manifest.update(recovered_runs=recovered)

            cand = build_candidate(frozen, backend=backend, derived=droot,
                                   progress=bridge, manifest=manifest)
            from .ai_enhance import enhance
            # Paid adjudications live beside the private ledger, even when
            # a Web/CLI caller explicitly selects a rebuildable cache root.
            # AdjudicationStore also reads the legacy cache location.
            artifact_dir = paths.adjudications_dir(ledger_dir)
            cand = enhance(cand, frozen, manifest, bridge, ai_config,
                           stop_requested=stop_ai, derived_root=droot,
                           artifact_root=artifact_dir, allow_reuse=True,
                           force_rejudge=force_rejudge,
                           resume_run=resumed, run_id=run_id)
            pkg = cand["pkg"]

            bridge("publish", 85)
            manifest.set_status(runtime.STATUS_PUBLISHING)
            input_provenance = manifest.load().get("input") or {}
            pub = publish_package(droot, pkg, cand["l2"],
                                  render_memory_md(pkg, []),
                                  provenance={
                                      key: input_provenance.get(key)
                                      for key in ("ledger_fingerprint",
                                                   "state_hash", "event_count",
                                                   "ledger_lines", "input_digest",
                                                   "semantic_input_event_ids")
                                      if key in input_provenance})
            runtime.mark_committed(manifest.run_dir, package=pkg["id"])
            manifest.set_status(
                runtime.STATUS_PUBLISHED,
                publish={"package": pub["package"],
                         "current": pub["current"],
                         "memory": pub["memory"],
                         "l2_request": pub["l2_request"]})

            # input recheck (dream v1: informational — the package pins
            # its own provenance; DeepDream modes gate on this instead).
            # Digest, not line count: a purge/repair rewrite with an
            # unchanged line count still counts as a change.
            input_changed = (runtime.ledger_input_digest(ledger_dir)
                             != manifest.load()["input"]["input_digest"])
            manifest.update(input_changed_during_run=input_changed)

            bridge("archive", 95)
            manifest.set_status(runtime.STATUS_ARCHIVING)
            l2_path = Path(pub["l2_request"]) if pub["l2_request"] else None
            archive_extras = {
                p.name: p for p in (
                    manifest.run_dir / "rsi.json",
                    manifest.run_dir / "ai-request.json",
                    manifest.run_dir / "ai-response.json",
                ) if p.is_file()
            }
            archive_extras.update(
                _collect_adjudication_extras(manifest, artifact_dir))
            archive, status = _finalize_run_archive(
                manifest=manifest, frozen=frozen, droot=droot, pkg=pkg,
                package_path=Path(pub["package"]), memory_path=pub["memory"],
                current_path=pub["current"], l2_path=l2_path, run_id=run_id,
                task_type="dream", extra_files=archive_extras,
                provenance=manifest.load().get("input"), resumed=resumed)
            bridge.finish()
        except BaseException as exc:
            bridge.fail(str(exc))
            manifest.set_status(
                runtime.STATUS_FAILED, ended_at=runtime.now_iso(),
                failure={"stage": "run", "error": str(exc)})
            if resumed:
                runtime.finish_resume_attempt(
                    manifest, status=runtime.STATUS_FAILED, error=str(exc))
            raise

    return {"rows": cand["rows"], "merged_groups": cand["merged_groups"],
            "watchlist": cand["watchlist_count"], "hot": cand["hot"],
            "package": pub["package"], "memory": pub["memory"],
            "current": pub["current"],
            "archive": str(archive) if archive else None,
            "l2_request": pub["l2_request"],
            "ledger_before": cand["lines"],
            "ledger_after": runtime.ledger_lines(ledger_dir),
            "run_id": run_id, "status": status, "resumed": resumed}


# ------------------------------------------------------------ run modes

class _PublishBoundProgress:
    """Progress wrapper that stops honoring callback exceptions once
    publication begins.

    A cancel raised from a web callback at the ``archive`` stage (after
    the receipt + pointer flip) would otherwise mark a PUBLISHED run
    failed/cancelled — a durable lie with no recovery path (H1). After
    the publication gate passes, stage callbacks are advisory only."""

    def __init__(self, cb):
        self._cb = cb
        self.publishing = False

    def __call__(self, stage: str, percent: float) -> None:
        if not self.publishing:
            self._cb(stage, percent)
            return
        try:
            self._cb(stage, percent)
        except Exception:  # noqa: BLE001, S110 — deliberate: a
            # published run must never be rolled back by a callback
            # error, so the swallow is the documented behavior
            pass


def run_audit(ledger_dir: Path, *, derived: str | Path | None = None,
              as_of: str | datetime | None = None,
              backend: str | None = None, progress=None) -> dict:
    """One audit-only DeepDream run under the shared P0 contract.

    Freezes the input, hard-gates on verify, runs every audit section,
    writes report.json + report.md into the run directory, and records
    everything in the run manifest. Publishes nothing."""
    report_cb = progress or (lambda stage, percent: None)
    ledger_dir = Path(ledger_dir)
    droot = paths_mod.derived_root(ledger_dir, derived)
    as_of_dt = _resolve_as_of(as_of)

    with runtime.task_lock(droot):
        manifest, frozen = runtime.start_run(
            ledger_dir, droot, task_type="deepdream", mode="audit-only",
            versions={"audit": AUDIT_VERSION},
            engine="engram.deepdream.run_audit")
        run_id = manifest.load()["run_id"]
        bridge = _ManifestProgress(report_cb, manifest)
        try:
            bridge("verify", 5)
            _recovered = recover_pending_deepdream(ledger_dir, droot, exclude_run_id=run_id)
            _recovered += runtime.recover_pending_runs(droot, exclude_run_id=run_id)
            if _recovered:
                manifest.update(recovered_runs=_recovered)

            core = _audit._audit_core(frozen, droot, as_of_dt, backend, bridge)
            report = _build_report(run_id, "audit-only", as_of_dt, frozen,
                                   core)
            run_dir = runtime.runs_dir(droot) / run_id
            report_json, report_md = _write_report_files(run_dir, report)
            manifest.update(
                report={"json": str(report_json),
                        "md": str(report_md),
                        "summary_digest": report["summary_digest"],
                        "hard_failed": report["hard_failed"]},
                candidate={"findings": report["counts"]["findings"],
                           "by_severity": report["counts"]["by_severity"],
                           "hard_failed": report["hard_failed"]},
                gates={"passed": not report["hard_failed"],
                       "hard_problems":
                           len(core["hard_problems"])},
                versions={"audit": AUDIT_VERSION,
                          "embedding_model":
                              (core["index"] or {}).get("model"),
                          "embedding_digest":
                              (core["index"] or {}).get("digest")})
            bridge.finish()
            manifest.set_status(runtime.STATUS_COMPLETE,
                                ended_at=runtime.now_iso())
        except BaseException as exc:
            bridge.fail(str(exc))
            manifest.set_status(
                runtime.STATUS_FAILED, ended_at=runtime.now_iso(),
                failure={"stage": "audit", "error": str(exc)})
            raise

    status = (runtime.STATUS_FAILED if report["hard_failed"]
              else runtime.STATUS_COMPLETE)
    return {"run_id": run_id, "status": status,
            "findings": report["counts"]["findings"],
            "by_severity": report["counts"]["by_severity"],
            "hard_failed": report["hard_failed"],
            "summary_digest": report["summary_digest"],
            "report": str(report_json), "report_md": str(report_md),
            "as_of": report["as_of"]}


def run_consolidate(ledger_dir: Path, *, derived: str | Path | None = None,
                    as_of: str | datetime | None = None,
                    backend: str | None = None, progress=None,
                    ai_config=None, stop_ai=None,
                    resume_run_id: str | None = None) -> dict:
    """Full DeepDream: audit → conservative candidate → diff → gates →
    run receipt + fenced intent → atomic pointer flip → archive (P2).

    Hard rules (PLAN §发布、失败与恢复):
    - verify problems or L0 coverage failures → run FAILED, report kept,
      current pointer untouched;
    - input changed after the freeze → status ``outdated``, candidate
      and report kept inert, nothing published, no receipt;
    - the receipt and immutable publish intent are persisted in the run
      record BEFORE the pointer flip; a crash between the two recovers
      idempotently or reports explicitly, without writing the ledger;
    - archive failure after publishing → ``backup-failed`` (已发布，备份
      失败), never a disguised success.
    """
    report_cb = progress or (lambda stage, percent: None)
    ledger_dir = Path(ledger_dir)
    droot = paths_mod.derived_root(ledger_dir, derived)
    as_of_dt = _resolve_as_of(as_of) if as_of is not None else None

    with runtime.task_lock(droot):
        strategy = _strategy_of(ai_config)
        manifest, frozen, resume_meta, resumed = _begin_run(
            ledger_dir, droot, task_type="deepdream",
            mode="audit-and-consolidate",
            engine="engram.deepdream.run_consolidate", label="DeepDream",
            resume_run_id=resume_run_id, strategy=strategy,
            versions={"audit": AUDIT_VERSION},
            as_of=(as_of_dt.isoformat(timespec="seconds")
                   if as_of_dt is not None else None))
        run_id = resume_meta["run_id"]
        if resumed:
            as_of_dt = _resolve_as_of(resume_meta.get("as_of"))
        else:
            as_of_dt = _resolve_as_of(as_of)
            manifest.update(
                as_of=as_of_dt.isoformat(timespec="seconds"),
                input={**manifest.load().get("input", {}),
                       "as_of": as_of_dt.isoformat(timespec="seconds")})
        init_doc = manifest.load()
        input_digest = init_doc["input"]["input_digest"]
        run_dir = runtime.runs_dir(droot) / run_id
        safe_cb = _PublishBoundProgress(report_cb)
        bridge = _ManifestProgress(safe_cb, manifest)
        archive: Path | None = None
        status = runtime.STATUS_RUNNING
        receipt_id: str | None = None
        pkg: dict | None = None
        diff: dict | None = None
        diff_path: Path | None = None
        report: dict = {}
        report_json = report_md = None
        try:
            bridge("verify", 5)
            _recovered = recover_pending_deepdream(ledger_dir, droot, exclude_run_id=run_id)
            _recovered += runtime.recover_pending_runs(droot, exclude_run_id=run_id)
            if _recovered:
                manifest.update(recovered_runs=_recovered)

            core = _audit._audit_core(frozen, droot, as_of_dt, backend, bridge)
            report = _build_report(run_id, "audit-and-consolidate",
                                   as_of_dt, frozen, core)
            report_json, report_md = _write_report_files(run_dir, report)

            if report["hard_failed"]:
                # 硬失败：任务失败，保留报告，当前指针不动
                manifest.update(
                    report={"json": str(report_json),
                            "md": str(report_md),
                            "summary_digest": report["summary_digest"],
                            "hard_failed": True},
                    gates={"passed": False,
                           "hard_problems": len(core["hard_problems"])})
                bridge.finish()
                manifest.set_status(
                    runtime.STATUS_FAILED, ended_at=runtime.now_iso(),
                    failure={"stage": "verify",
                             "error": "ledger verification failed —"
                                      " nothing published"})
                status = runtime.STATUS_FAILED
                return _consolidate_result(run_id, status, report,
                                           report_json, report_md,
                                           None, None, resumed=resumed)

            # ---- candidate: conservative grouping over the frozen set.
            # The package body is NOT extended with run-specific fields:
            # identical input keeps the identical content-addressed id
            # whether dream or deepdream built it. DeepDream provenance
            # lives in the receipt, the run manifest, and a sidecar.
            bridge("candidate", 82)
            cand = build_candidate(
                frozen, backend=backend, derived=droot)
            from .ai_enhance import enhance
            # Persist paid adjudications beside the private ledger; the
            # store also reads the historical derived-cache location.
            artifact_dir = paths_mod.adjudications_dir(ledger_dir)
            # DeepDream is the fresh-eyes full audit: it keeps the durable
            # artifact trail but deliberately does not reuse prior model
            # judgments unless a future explicit mode opts in.
            cand = enhance(cand, frozen, manifest, bridge, ai_config, as_of_dt,
                           stop_requested=stop_ai, derived_root=droot,
                           artifact_root=artifact_dir, allow_reuse=False,
                           resume_run=resumed, run_id=run_id)
            pkg = cand["pkg"]
            # Schema-3 packages keep semantic identity in their body and
            # operational provenance in the run record.  Record the full
            # frozen replay summary here for audit/backup/recovery fences.
            manifest.update(
                input={**manifest.load().get("input", {}),
                       "ledger_fingerprint": core["meta"].get(
                           "ledger_fingerprint"),
                       "state_hash": core["meta"].get("state_hash"),
                       "event_count": int(core["meta"].get(
                           "event_count", cand.get("lines", 0))),
                       "ledger_lines": runtime.ledger_lines(frozen),
                       "semantic_input_digest": pkg.get(
                           "semantic_input_digest"),
                       "semantic_input_event_ids": core.get(
                           "semantic_input_event_ids", [])})
            gates = {
                "l0": pkg["gates"]["l0"],
                "l1": {k: v for k, v in pkg["gates"]["l1"].items()
                       if k != "readings"},
                "l1_readings": len(pkg["gates"]["l1"].get("readings")
                                   or []),
                "verify_ok": True,
            }

            # ---- diff vs the published baseline (comparison material)
            bridge("diff", 86)
            diff = diff_baselines(core["current_pkg"], pkg)
            diff["coverage"]["user_explicit"] = {
                "old": _explicit_count(core["current_pkg"]),
                "new": gates["l0"]["explicit_user"]}
            diff_path = run_dir / "diff.json"
            paths_mod.atomic_write_text(
                diff_path, json.dumps(diff, ensure_ascii=False, indent=2))

            # write the INERT artifacts first: package + l2 + report +
            # diff. Nothing is published until the pointer flips.
            pkg_dir = droot / "packages"
            pkg_dir.mkdir(parents=True, exist_ok=True)
            pkg_path = pkg_dir / f"{pkg['id']}.json"
            paths_mod.atomic_write_text(
                pkg_path, json.dumps(pkg, ensure_ascii=False, indent=2))
            l2_path = None
            if cand["l2"] is not None:
                l2_path = pkg_dir / f"{pkg['id']}.l2-request.json"
                paths_mod.atomic_write_text(
                    l2_path,
                    json.dumps(cand["l2"], ensure_ascii=False, indent=2))
            # sidecar: deepdream provenance for this candidate (the
            # package body itself stays canonical/reproducible)
            sidecar_path = pkg_dir / f"{pkg['id']}.deepdream.json"
            paths_mod.atomic_write_text(sidecar_path, json.dumps({
                "run_id": run_id,
                "task_type": "deepdream",
                "audit_summary_digest": report["summary_digest"],
                "audit_findings": report["counts"]["by_severity"],
                "as_of": report["as_of"],
                "diff": {k: diff[k] for k in ("members", "groups",
                                              "watchlist", "coverage",
                                              "model")},
            }, ensure_ascii=False, indent=2))

            manifest.update(
                report={"json": str(report_json),
                        "md": str(report_md),
                        "summary_digest": report["summary_digest"],
                        "hard_failed": False},
                candidate={"package": pkg["id"],
                           "content_digest": pkg["content_digest"],
                           "rows": cand["rows"],
                           "merged_groups": cand["merged_groups"],
                           "watchlist": cand["watchlist_count"],
                           "findings": report["counts"]["findings"]},
                diff={"json": str(diff_path),
                      "members_distance": diff["members"]["distance"],
                      "model_changed": diff["model"]["changed"]},
                gates={"passed": True, **gates})

            # ---- publication gate: input recheck (freeze vs live).
            # The (name, size, content) digest catches a purge/repair
            # rewrite even when the line count happens to survive.
            bridge("publish", 90)
            if runtime.ledger_input_digest(ledger_dir) != input_digest:
                manifest.set_status(
                    runtime.STATUS_OUTDATED, ended_at=runtime.now_iso(),
                    candidate_retained={"package": str(pkg_path),
                                        "report": str(report_json),
                                        "diff": str(diff_path)},
                    note="input changed after freeze — candidate kept"
                         " inert; re-run deepdream")
                bridge.finish()
                status = runtime.STATUS_OUTDATED
                return _consolidate_result(
                    run_id, status, report, report_json, report_md,
                    diff_path, None, pkg=pkg["id"], receipt=None,
                    diff_data=diff, resumed=resumed)

            # from here on the run is publish-bound: a cancel (or any
            # callback error) must not fail an already/soon-published
            # run — the durable record can only move forward (H1)
            safe_cb.publishing = True
            manifest.set_status(runtime.STATUS_PUBLISHING)

            # ---- durable run receipt + fenced intent.  These files are
            # independent of the source ledger; the legacy event-shaped
            # object is retained only as a compatibility representation.
            audit_summary = {
                "run_id": run_id,
                "summary_digest": report["summary_digest"],
                "findings": report["counts"]["by_severity"],
                "hard_failed": False,
            }
            receipt = _receipt_event(run_id, pkg, gates, audit_summary)
            receipt_id = receipt["id"]
            pointer_state, previous_pointer = runtime.current_pointer_state(droot)
            if pointer_state == "corrupt":
                raise RuntimeError(
                    "current pointer is present but corrupt; publish refused")
            input_provenance = manifest.load().get("input", {})
            intent_provenance = {
                key: input_provenance.get(key)
                for key in ("ledger_fingerprint", "state_hash", "event_count",
                            "ledger_lines", "input_digest",
                            "semantic_input_digest",
                            "semantic_input_event_ids")
                if key in input_provenance
            }
            intent_provenance.update({
                "task_type": "deepdream",
                "run_id": run_id,
                "audit_summary_digest": report["summary_digest"],
            })
            intent = runtime.persist_publish_intent(
                run_dir,
                package=pkg["id"],
                content_digest=pkg["content_digest"],
                previous_pointer=previous_pointer,
                expected_input_digest=input_digest,
                receipt_id=receipt_id,
                provenance=intent_provenance)
            receipt_record = runtime.persist_publish_receipt(
                run_dir,
                receipt_id=receipt_id,
                payload=receipt["payload"],
                actor=receipt["actor"],
                recorded_at=runtime.now_iso())
            manifest.update(
                # Keep publish_receipt_event as an id alias for old readers;
                # it no longer denotes an event appended to the ledger.
                publish_receipt_event=receipt_id,
                publish_receipt_id=receipt_id,
                publish_receipt={
                    "schema_version": receipt_record["schema_version"],
                    "receipt_id": receipt_id,
                    "path": str(run_dir / receipt_record.get(
                        "record_path", "publish_receipt.json")),
                    "source": "run-record",
                },
                publish_intent={
                    "schema_version": intent["schema_version"],
                    "path": str(run_dir / intent.get(
                        "record_path", "PUBLISH_INTENT.json")),
                    "package": intent["package"],
                    "content_digest": intent["content_digest"],
                    "previous_pointer": intent["previous_pointer"],
                    "expected_input_digest": intent[
                        "expected_input_digest"],
                })

            # ---- then the atomic pointer flip + commit mark
            pub = _publish_recovery._flip_pointer(
                droot, pkg, render_memory_md(pkg, []), cand["l2"],
                provenance=(manifest.load().get("input") or {}))
            runtime.mark_committed(run_dir, package=pkg["id"])
            manifest.set_status(
                runtime.STATUS_PUBLISHED,
                publish={"package": str(pkg_path),
                         "l2_request": str(l2_path) if l2_path else None,
                         "receipt_event": receipt_id,
                         "receipt_source": "run-record",
                         "intent": str(run_dir / intent.get(
                             "record_path", "PUBLISH_INTENT.json")),
                         "receipt": str(run_dir / receipt_record.get(
                             "record_path", "publish_receipt.json")),
                         **pub})

            # ---- consistent archive from the frozen set
            bridge("archive", 95)
            manifest.set_status(runtime.STATUS_ARCHIVING)
            archive_extras = {
                "report.json": Path(report_json),
                "report.md": Path(report_md),
                "diff.json": Path(diff_path),
                "candidate-sidecar.json": Path(sidecar_path),
                "ai-request.json": run_dir / "ai-request.json",
                "ai-response.json": run_dir / "ai-response.json",
            }
            for source_name, source_path in (
                    ("publish-receipt.json", run_dir / receipt_record.get(
                        "record_path", "publish_receipt.json")),
                    ("publish-intent.json", run_dir / intent.get(
                        "record_path", "PUBLISH_INTENT.json"))):
                if source_path.is_file():
                    archive_extras[source_name] = source_path
            attempts_dir = run_dir / "publish-attempts"
            for source_path in sorted(attempts_dir.glob("*.json")) \
                    if attempts_dir.is_dir() else ():
                archive_extras[f"publish-attempts/{source_path.name}"] = \
                    source_path
            archive_extras = {
                name: path for name, path in archive_extras.items()
                if path.is_file()
            }
            archive_extras.update(
                _collect_adjudication_extras(manifest, artifact_dir))
            archive, status = _finalize_run_archive(
                manifest=manifest, frozen=frozen, droot=droot, pkg=pkg,
                package_path=Path(pkg_path), memory_path=pub["memory"],
                current_path=pub["current"], l2_path=l2_path,
                run_id=run_id, task_type="deepdream",
                extra_files=archive_extras,
                provenance=(manifest.load().get("input") or {}),
                resumed=resumed,
                last_run_extra={"task_type": "deepdream"},
                archive_kwargs={"publish_receipt": receipt_record,
                                "publish_intent": intent})
            bridge.finish()
        except BaseException as exc:
            bridge.fail(str(exc))
            if runtime.committed(run_dir) is not None:
                # the pointer flipped and the receipt is in: the run is
                # published, so the durable record may never sink below
                # backup-failed (re-archive stays available, H1)
                manifest.set_status(
                    runtime.STATUS_BACKUP_FAILED,
                    ended_at=runtime.now_iso(),
                    archive={"status": "failed", "path": None,
                             "error": str(exc)},
                    failure={"stage": "consolidate", "error": str(exc)})
            elif (_receipt_for_run(ledger_dir, droot, run_id,
                                   manifest.load()) is not None
                  and runtime.load_publish_intent(run_dir) is not None):
                # The local receipt + intent landed but the pointer never
                # flipped: keep the manifest LIVE so the next task's
                # fenced recovery completes (or explicitly refutes) the
                # pending publish instead of burying it as failed.
                manifest.update(
                    failure={"stage": "publish", "error": str(exc),
                             "note": "receipt appended; pending publish"
                                     " is left for idempotent recovery"})
            else:
                manifest.set_status(
                    runtime.STATUS_FAILED, ended_at=runtime.now_iso(),
                    failure={"stage": "consolidate", "error": str(exc)})
                if resumed:
                    runtime.finish_resume_attempt(
                        manifest, status=runtime.STATUS_FAILED, error=str(exc))
            raise

    return _consolidate_result(run_id, status, report, report_json,
                               report_md, diff_path, archive,
                               pkg=pkg.get("id") if pkg else None,
                               receipt=receipt_id, diff_data=diff,
                               resumed=resumed)


def _explicit_count(pkg: dict | None) -> int:
    if not pkg:
        return 0
    return pkg.get("gates", {}).get("l0", {}).get("explicit_user", 0)


def _consolidate_result(run_id, status, report, report_json, report_md,
                        diff_path, archive, *, pkg=None, receipt=None,
                        diff_data=None, resumed=False):
    out = {"run_id": run_id, "status": status,
           "findings": report["counts"]["findings"],
           "by_severity": report["counts"]["by_severity"],
           "hard_failed": report["hard_failed"],
           "summary_digest": report["summary_digest"],
           "report": str(report_json), "report_md": str(report_md),
           "diff": str(diff_path) if diff_path else None,
           "archive": str(archive) if archive else None,
           "package": pkg, "receipt_event": receipt,
           "as_of": report["as_of"], "resumed": bool(resumed)}
    if diff_data is not None:
        out["members_distance"] = diff_data["members"]["distance"]
        out["model_changed"] = diff_data["model"]["changed"]
    return out
