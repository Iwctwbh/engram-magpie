"""Shared Dream/DeepDream run contract (PLAN-deepdream P0).

One execution model behind every consolidation task, CLI or Web:

  task lock      cross-process byte lock on <derived>/.dream-task.lock —
                 CLI and the Web job serialize through the SAME file, so
                 "one dream at a time" is a machine property, not a
                 per-process hope. The OS releases the lock when the
                 holder dies: the lock IS the lease.
  frozen input   ledger chunks are copied into <derived>/runs/<run_id>/
                 frozen/ledger under the append lock (a brief, bounded
                 pause of writers), and EVERY downstream consumer — node
                 replay, archive SQLite, archive chunk copies — reads
                 that frozen set. A concurrent append after the freeze
                 is simply not part of the run, and the manifest says so.
  run manifest   <derived>/runs/<run_id>/manifest.json is atomically
                 updated through a status state machine with per-stage
                 timings, input digests, versions, gate results, and the
                 failure reason. Readers (Web) only ever see complete
                 JSON via atomic replaces.
  commit marks   COMMITTED is written right after the current.json flip
                 and ARCHIVED after a finished archive. A crash between
                 the flip and the manifest update is recovered
                 idempotently by the NEXT task (which necessarily holds
                 the task lock): published-but-unarchived runs become
                 ``backup-failed`` (re-archive available), interrupted
                 pre-flip runs become ``failed`` with nothing published.

Statuses: running → publishing → published → archiving → complete,
with failed / cancelled / outdated / backup-failed as exits. Archive
failure after a successful publish is ``backup-failed`` — visible as
"published, backup failed", never disguised as full success.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from .. import paths as paths_mod
from ..domain.times import as_of_text
from ..ledger import append_lock
from ..paths import atomic_replace, atomic_write_text, byte_lock

RUNTIME_VERSION = "dream-runtime/2"
TASK_LOCK_TIMEOUT_S = 5.0
PUBLISH_INTENT_SCHEMA = "dream-publish-intent/1"
PUBLISH_RECEIPT_SCHEMA = "dream-publish-receipt/1"

STATUS_RUNNING = "running"
STATUS_PUBLISHING = "publishing"
STATUS_PUBLISHED = "published"
STATUS_ARCHIVING = "archiving"
STATUS_COMPLETE = "complete"
STATUS_BACKUP_FAILED = "backup-failed"
STATUS_FAILED = "failed"
STATUS_CANCELLED = "cancelled"
STATUS_OUTDATED = "outdated"

# A run left in one of these states on disk belongs to a dead task: a
# live task would be holding the task lock, and recovery only runs
# inside the lock.
LIVE_STATES = _LIVE_STATES = {
    STATUS_RUNNING, STATUS_PUBLISHING, STATUS_PUBLISHED, STATUS_ARCHIVING}

TASK_TYPES = ("dream", "deepdream")
_RUN_ID = re.compile(r"(?:dream|deepdream)-\d{8}-\d{6}-[0-9a-f]{6}\Z")


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _iso(dt: datetime | None = None) -> str:
    return (dt or _utc_now()).isoformat(timespec="milliseconds")


def now_iso() -> str:
    """Public timestamp helper for run orchestration code."""
    return _iso()


def _normalize_as_of(value) -> str | None:
    return as_of_text(value)


# ------------------------------------------------------------- task lock

def task_lock_path(derived_root: str | Path) -> Path:
    return Path(derived_root) / ".dream-task.lock"


@contextmanager
def task_lock(derived_root: str | Path,
              timeout: float = TASK_LOCK_TIMEOUT_S):
    """Serialize Dream/DeepDream tasks across processes.

    Scope note: the lock guards DERIVED artifacts (packages, current
    pointer, history, runs) under one derived root — unlike the ledger
    append lock it correctly derives from the derived root. Two tasks
    with different derived roots touch disjoint artifact trees."""
    with byte_lock(task_lock_path(derived_root), timeout,
                   busy="dream task"):
        yield


# ------------------------------------------------------------- run dirs

def runs_dir(derived_root: str | Path) -> Path:
    return Path(derived_root) / "runs"


def new_run_id(task_type: str) -> str:
    stamp = _utc_now().astimezone().strftime("%Y%m%d-%H%M%S")
    return f"{task_type}-{stamp}-{os.urandom(3).hex()}"


class RunManifest:
    """Atomic, append-friendly state record for one task run."""

    def __init__(self, run_dir: Path):
        self.run_dir = Path(run_dir)
        self.path = self.run_dir / "manifest.json"

    def load(self) -> dict:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            return {}

    def update(self, **fields) -> dict:
        doc = self.load()
        doc.update(fields)
        doc["status_updated_at"] = _iso()
        self.run_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_text(self.path,
                          json.dumps(doc, ensure_ascii=False, indent=2))
        return doc

    def set_status(self, status: str, **fields) -> dict:
        return self.update(status=status, **fields)

    @contextmanager
    def stage(self, name: str, detail: dict | None = None):
        """Record one named stage with start/end timestamps."""
        started = _utc_now()
        doc = self.load()
        stages = [s for s in doc.get("stages", []) if s.get("name") != name]
        stages.append({"name": name, "started_at": _iso(started),
                       "detail": detail or {}})
        self.update(stages=stages)
        try:
            yield
        except BaseException as exc:
            stages = [s for s in self.load().get("stages", [])
                      if s.get("name") != name]
            stages.append({"name": name, "started_at": _iso(started),
                           "ended_at": _iso(), "status": "failed",
                           "error": str(exc)})
            self.update(stages=stages)
            raise
        stages = [s for s in self.load().get("stages", [])
                  if s.get("name") != name]
        stages.append({"name": name, "started_at": _iso(started),
                       "ended_at": _iso(), "status": "ok"})
        self.update(stages=stages)

    def progress(self, stage: str, percent: float) -> None:
        self.update(progress={"stage": stage, "percent": percent})


def start_run(ledger_dir: Path, derived_root: str | Path, *,
              task_type: str, mode: str, versions: dict | None = None,
              engine: str = "") -> tuple[RunManifest, Path]:
    """Create the run directory + initial manifest, freeze the input.

    Caller must hold the task lock. Returns (manifest, frozen_ledger_dir).
    """
    if task_type not in TASK_TYPES:
        raise ValueError(f"unknown task type {task_type!r}")
    ledger_dir = Path(ledger_dir)
    derived = Path(derived_root)
    run_id = new_run_id(task_type)
    run_dir = runs_dir(derived) / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    manifest = RunManifest(run_dir)
    frozen = freeze_ledger(ledger_dir, run_dir)
    manifest.update(
        manifest_version=1,
        runtime_version=RUNTIME_VERSION,
        run_id=run_id,
        task_type=task_type,
        mode=mode,
        engine=engine,
        status=STATUS_RUNNING,
        started_at=_iso(),
        ended_at=None,
        host={"pid": os.getpid()},
        input={
            "frozen_at": frozen["frozen_at"],
            "ledger_chunks": frozen["chunks"],
            "ledger_lines": frozen["lines"],
            "input_digest": frozen["input_digest"],
        },
        versions=versions or {},
        stages=[],
        progress={"stage": "freeze", "percent": 0},
        candidate={},
        gates={},
        publish={},
        source_ledger_writes=0,
        archive={"status": "skipped", "path": None, "error": None},
    )
    return manifest, run_dir / "frozen" / "ledger"


def _resume_error(run_id: str, reason: str, **extra) -> dict:
    return {"run_id": run_id, "can_resume": False, "reason": reason,
            **extra}


def _resume_artifact_info(ledger_dir: Path, derived: Path,
                          run_dir: Path, ai: dict) -> tuple[int, str | None]:
    """Count only verified same-run artifact references for resume safety."""
    if not isinstance(ai, dict) or ai.get("status") in {
            None, "disabled", "no-candidates"}:
        return 0, None
    raw_ids = ai.get("artifacts")
    if raw_ids is None:
        if isinstance(ai.get("completed"), int) and ai["completed"] > 0:
            return 0, "run has completed AI work without artifact references"
        return 0, None
    if not isinstance(raw_ids, list) or any(not isinstance(value, str)
                                            for value in raw_ids):
        return 0, "run artifact references are malformed"
    try:
        from ..paths import adjudications_dir
        from .artifacts import (
            AdjudicationStore,
            has_complete_semantic_binding,
            verify_artifact,
        )
        store = AdjudicationStore(
            run_dir / "frozen" / "ledger", derived,
            root=adjudications_dir(ledger_dir))
        restored = 0
        for artifact_id in sorted(set(raw_ids)):
            path = store._find_path(artifact_id)
            if not path.is_file():
                return 0, f"run artifact {artifact_id!r} is missing"
            doc = json.loads(path.read_text(encoding="utf-8"))
            valid, _reason = verify_artifact(doc, expected_path=path)
            if not valid or not has_complete_semantic_binding(doc):
                return 0, (
                    "run contains legacy adjudication artifacts without"
                    " safe semantic bindings; start a new run")
            if doc.get("source_run_id") == run_dir.name:
                restored += 1
        return restored, None
    except (OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
        return 0, f"run adjudication artifacts are unreadable: {exc}"


def resumable_run(ledger_dir: str | Path, derived_root: str | Path,
                  run_id: str, *, task_type: str | None = None,
                  mode: str | None = None,
                  as_of: str | None = None,
                  strategy: dict | None = None) -> dict:
    """Inspect whether an existing run can safely continue in-place.

    The check is read-only.  It fences path traversal, task/mode mixing,
    missing or altered frozen input, completed publication, and changed
    ``as_of``/model strategy before a caller starts any model work.
    """
    if not isinstance(run_id, str) or not _RUN_ID.fullmatch(run_id):
        return _resume_error(str(run_id), "invalid run id")
    derived = Path(derived_root).resolve()
    root = runs_dir(derived).resolve()
    run_dir = (root / run_id).resolve()
    if run_dir.parent != root:
        return _resume_error(run_id, "run id escapes the derived runs root")
    manifest = RunManifest(run_dir)
    doc = manifest.load()
    if not doc:
        return _resume_error(run_id, "run manifest not found")
    actual_type = doc.get("task_type", "dream")
    if task_type is not None and actual_type != task_type:
        return _resume_error(run_id, f"run belongs to task {actual_type!r},"
                             f" not {task_type!r}", task_type=actual_type)
    actual_mode = doc.get("mode")
    if mode is not None and actual_mode != mode:
        return _resume_error(run_id, f"run mode is {actual_mode!r},"
                             f" not {mode!r}", mode=actual_mode)
    frozen = run_dir / "frozen" / "ledger"
    if not frozen.is_dir():
        return _resume_error(run_id, "frozen input directory is missing")
    expected_input = (doc.get("input") or {}).get("input_digest")
    if not isinstance(expected_input, str) or not expected_input:
        return _resume_error(run_id, "run has no frozen input digest")
    try:
        _chunks, frozen_lines, frozen_digest = _scan_ledger_chunks(frozen)
    except OSError as exc:
        return _resume_error(run_id, f"frozen input is unreadable: {exc}")
    if frozen_digest != expected_input:
        return _resume_error(run_id,
                             "frozen input digest no longer matches manifest")

    # Resume keeps the original frozen set.  A changed live source is an
    # explicit boundary error; callers must start a new run against it.
    try:
        live_digest = ledger_input_digest(ledger_dir)
    except OSError as exc:
        return _resume_error(run_id, f"live input is unreadable: {exc}")
    if live_digest != expected_input:
        return _resume_error(
            run_id, "source input changed since the run was frozen;"
            " start a new run", input_changed=True,
            expected_input_digest=expected_input,
            live_input_digest=live_digest)

    recorded_as_of = doc.get("as_of") or (doc.get("input") or {}).get("as_of")
    report = doc.get("report") or {}
    if recorded_as_of is None and isinstance(report, dict):
        recorded_as_of = report.get("as_of")
    if as_of is not None and recorded_as_of is not None \
            and _normalize_as_of(as_of) != _normalize_as_of(recorded_as_of):
        return _resume_error(run_id,
                             "as_of differs from the frozen run;"
                             " continue with the original value",
                             recorded_as_of=recorded_as_of)
    if as_of is not None and recorded_as_of is None:
        return _resume_error(run_id,
                             "run has no recorded as_of; cannot safely resume")

    previous_strategy = (doc.get("ai") or {}).get("strategy_binding")
    if strategy is not None:
        if not isinstance(previous_strategy, dict):
            return _resume_error(run_id,
                                 "run has no recorded model strategy")
        if previous_strategy != strategy:
            return _resume_error(
                run_id, "model/prompt strategy changed since the run;"
                " continue with the original strategy")

    status = doc.get("status")
    ai = doc.get("ai") or {}
    pending = ai.get("pending")
    if pending is None and isinstance(ai.get("total"), int) \
            and isinstance(ai.get("completed"), int):
        pending = max(0, ai["total"] - ai["completed"])
    if isinstance(pending, bool) or not isinstance(pending, int):
        pending = None
    committed_mark = committed(run_dir)
    partial_complete = status == STATUS_COMPLETE and \
        str(ai.get("status", "")) in {"stopped", "partial", "failed"} \
        and (pending or 0) > 0
    if committed_mark is not None and status in {
            STATUS_PUBLISHED, STATUS_ARCHIVING, STATUS_COMPLETE} \
            and not partial_complete:
        return _resume_error(
            run_id, "publication is already committed; resume archive or"
            " start a new run", status=status, committed=True)
    if status == STATUS_OUTDATED:
        return _resume_error(run_id,
                             "run input is outdated and cannot be resumed")
    if status == STATUS_BACKUP_FAILED:
        return _resume_error(run_id,
                             "run is published with a backup failure;"
                             " use rearchive instead")
    if (doc.get("gates") or {}).get("hard_problems"):
        return _resume_error(run_id,
                             "run failed ledger verification and cannot resume")
    restored_artifacts, artifact_error = _resume_artifact_info(
        Path(ledger_dir), derived, run_dir, ai)
    if artifact_error:
        return _resume_error(run_id, artifact_error)
    recoverable_failure = status in {STATUS_FAILED, STATUS_CANCELLED} \
        and committed_mark is None
    resumable_status = status in LIVE_STATES or (
        status in {STATUS_COMPLETE, STATUS_FAILED, STATUS_CANCELLED}
        and str(ai.get("status", "")) in {"stopped", "partial", "failed"}
        and (pending or 0) > 0
    ) or recoverable_failure
    if not resumable_status:
        return _resume_error(
            run_id, f"run status {status!r} has no resumable work",
            status=status, pending=pending or 0)
    if status in LIVE_STATES and committed_mark is not None:
        return _resume_error(
            run_id, "publication commit exists; recover publication before"
            " continuing semantic work", status=status, committed=True)
    return {
        "run_id": run_id, "can_resume": True, "reason": "ok",
        "task_type": actual_type, "mode": actual_mode, "status": status,
        "frozen_dir": str(frozen), "frozen_input_digest": expected_input,
        "frozen_lines": frozen_lines, "as_of": recorded_as_of,
        "pending": pending or 0, "previous_strategy": previous_strategy,
        "restored_groups": restored_artifacts,
    }


def load_resumable_run(ledger_dir: str | Path, derived_root: str | Path,
                       run_id: str, **kwargs):
    """Return ``(manifest, frozen_ledger_dir, info)`` or raise clearly."""
    info = resumable_run(ledger_dir, derived_root, run_id, **kwargs)
    if not info.get("can_resume"):
        raise ValueError(f"cannot resume run {run_id!r}: {info['reason']}")
    run_dir = runs_dir(derived_root).resolve() / run_id
    return RunManifest(run_dir), Path(info["frozen_dir"]), info


def resume_info(ledger_dir: str | Path, derived_root: str | Path,
                run_id: str, task_type: str, *,
                strategy: dict | None = None,
                ai_requested: bool = False) -> dict:
    """Public read-only resume preflight for API/CLI clients.

    The engine repeats this validation immediately before work starts; this
    helper is only for a truthful UI decision and never reserves a run.
    The CALLER computes the strategy binding (``ai_enhance.strategy_of``) —
    this module never imports the AI layer.
    """
    info = resumable_run(ledger_dir, derived_root, run_id,
                         task_type=task_type, strategy=strategy)
    run_dir = (runs_dir(derived_root).resolve() / run_id
               if isinstance(run_id, str) and _RUN_ID.fullmatch(run_id)
               else None)
    doc = RunManifest(run_dir).load() if run_dir is not None else {}
    ai = doc.get("ai") or {}
    restored = info.get("restored_groups",
                       ai.get("restored", ai.get("resumed", 0)))
    decisions = ai.get("decisions") or []
    if isinstance(decisions, list):
        run_decisions = [item for item in decisions
                         if isinstance(item, dict)
                         and item.get("reusable")
                         and item.get("artifact_id")
                         and item.get("source_run_id") == run_id]
        if run_decisions and not info.get("restored_groups"):
            restored = len(run_decisions)
    pending = info.get("pending")
    info.update({
        "eligible": bool(info.get("can_resume")),
        "ai_enabled": ai_requested or ai.get("status") not in
        (None, "disabled"),
        "restored_groups": int(restored) if isinstance(restored, int) else 0,
        "pending_total": pending,
    })
    return info


def _resume_prepared_path(run_dir: Path) -> Path:
    return run_dir / "RESUME_PREPARED.json"


def _read_resume_prepared(run_dir: Path) -> dict | None:
    path = _resume_prepared_path(run_dir)
    if not path.is_file():
        return None
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError("resume preparation record is unreadable") from exc
    if (not isinstance(value, dict)
            or value.get("schema_version") != 1
            or not isinstance(value.get("attempt"), int)
            or value.get("run_id") not in (None, run_dir.name)):
        raise TypeError("resume preparation record is invalid")
    return value


def _complete_resume_preparation(run_dir: Path) -> dict | None:
    """Finish marker moves recorded before a crash, idempotently."""
    prepared = _read_resume_prepared(run_dir)
    if prepared is None:
        return None
    root = run_dir.resolve()

    def safe_path(raw, field):
        if not isinstance(raw, str) or not raw or Path(raw).is_absolute():
            raise ValueError(f"resume preparation has invalid {field} path")
        path = (run_dir / raw).resolve()
        if not path.is_relative_to(root):
            raise ValueError(f"resume preparation {field} escapes run root")
        return path

    for field in ("commit_move", "archive_move"):
        move = prepared.get(field)
        if not isinstance(move, dict):
            continue
        source = safe_path(move.get("source"), f"{field}.source")
        target = safe_path(move.get("target"), f"{field}.target")
        if source.exists() and target.exists():
            raise ValueError(f"resume preparation conflict for {field}")
        if source.exists():
            atomic_replace(source, target)
        elif not target.exists():
            raise ValueError(f"resume preparation lost {field} marker")
    summary = prepared.get("summary")
    if isinstance(summary, dict):
        target = safe_path(summary.get("path"), "summary")
        if not target.is_file():
            atomic_write_text(target, json.dumps(
                summary.get("document") or {}, ensure_ascii=False, indent=2))
    return prepared


def begin_resume_attempt(manifest: RunManifest, *, reason: str = "resume") -> dict:
    """Record a same-run continuation attempt without changing run_id.

    Marker moves are preceded by ``RESUME_PREPARED.json``.  If the process
    dies during this short transition, the next continuation completes the
    moves before recording the same attempt, preserving publication state.
    """
    run_dir = manifest.run_dir
    prepared = _complete_resume_preparation(run_dir)
    doc = manifest.load()
    attempts = [item for item in (doc.get("resume_attempts") or [])
                if isinstance(item, dict)]
    if prepared is not None:
        number = prepared["attempt"]
        existing = next((item for item in attempts
                         if item.get("attempt") == number), None)
        if existing is not None:
            _resume_prepared_path(run_dir).unlink(missing_ok=True)
            return existing
        prior_commit = prepared.get("previous_commit")
        prior_archive = prepared.get("previous_archive")
        summary_path = run_dir / str(
            (prepared.get("summary") or {}).get("path", ""))
    else:
        number = len(attempts) + 1
        folder = run_dir / "publish-attempts"
        folder.mkdir(parents=True, exist_ok=True)
        prior_commit = committed(run_dir)
        commit_target = None
        if prior_commit is not None:
            revisions = [int(match.group(1)) for path in
                         folder.glob("commit-*.json")
                         if (match := re.fullmatch(r"commit-(\d+)\.json",
                                                   path.name))]
            commit_target = Path("publish-attempts") / \
                f"commit-{max(revisions, default=-1) + 1:04d}.json"
        prior_archive = None
        archive_target = None
        archived = run_dir / "ARCHIVED"
        if archived.is_file():
            prior_archive = json.loads(archived.read_text(encoding="utf-8"))
            revisions = [int(match.group(1)) for path in
                         folder.glob("archive-*.json")
                         if (match := re.fullmatch(r"archive-(\d+)\.json",
                                                   path.name))]
            archive_target = Path("publish-attempts") / \
                f"archive-{max(revisions, default=-1) + 1:04d}.json"
        summary_path = folder / f"manifest-{number:04d}.json"
        summary_doc = {key: doc.get(key) for key in (
            "run_id", "task_type", "mode", "status", "started_at",
            "ended_at", "input", "candidate", "ai", "publish", "archive")
                       if key in doc}
        prepared_doc = {
            "schema_version": 1, "run_id": doc.get("run_id", run_dir.name),
            "attempt": number, "reason": reason,
            "previous_commit": prior_commit,
            "previous_archive": prior_archive,
            "commit_move": ({"source": "COMMITTED", "target": str(commit_target)}
                            if commit_target else None),
            "archive_move": ({"source": "ARCHIVED", "target": str(archive_target)}
                             if archive_target else None),
            "summary": {"path": str(summary_path.relative_to(run_dir)),
                        "document": summary_doc},
            "prepared_at": _iso(),
        }
        atomic_write_text(_resume_prepared_path(run_dir),
                          json.dumps(prepared_doc, ensure_ascii=False, indent=2))
        prepared = _complete_resume_preparation(run_dir) or prepared_doc
    attempt = {"attempt": number, "reason": reason,
               "started_at": prepared.get("prepared_at", _iso()),
               "status": STATUS_RUNNING,
               "previous_commit": prior_commit,
               "previous_archive": prior_archive,
               "summary": str(summary_path)}
    attempts.append(attempt)
    manifest.update(resume_attempts=attempts,
                    resume_attempt=attempt,
                    resumed_from_status=doc.get("status"))
    _resume_prepared_path(run_dir).unlink(missing_ok=True)
    return attempt


def finish_resume_attempt(manifest: RunManifest, *, status: str,
                          error: str | None = None) -> dict:
    doc = manifest.load()
    attempts = [item for item in (doc.get("resume_attempts") or [])
                if isinstance(item, dict)]
    if attempts:
        attempts[-1] = {**attempts[-1], "ended_at": _iso(),
                        "status": status, **({"error": error}
                                               if error else {})}
    return manifest.update(resume_attempts=attempts,
                           resume_attempt=attempts[-1] if attempts else None)



def _scan_ledger_chunks(ledger_dir: Path) -> tuple[list[str], int, str]:
    """One pass over the sorted ``*.jsonl`` chunks.

    Returns (chunk names, line count, digest). The digest covers every
    chunk's name, byte size, AND full content, so a purge/repair that
    rewrites chunks — even one preserving the exact line count —
    changes it."""
    h = hashlib.sha256()
    chunks: list[str] = []
    lines = 0
    for f in sorted(Path(ledger_dir).glob("*.jsonl")):
        with f.open("rb") as fh:
            data = fh.read()
        chunks.append(f.name)
        lines += data.count(b"\n")
        paths_mod.digest_update_file(h, f.name, data)
    return chunks, lines, "sha256:" + h.hexdigest()


def freeze_ledger(ledger_dir: Path, run_dir: Path) -> dict:
    """Copy every ledger chunk into <run_dir>/frozen/ledger.

    Runs under the ledger append lock: appends pause for the copy (fast
    — chunks are small), so the frozen set is a consistent committed
    prefix, never a mid-write tear. After the lock is released, writers
    continue freely; the run keeps reading the frozen copy.
    """
    ledger_dir = Path(ledger_dir)
    frozen_dir = run_dir / "frozen" / "ledger"
    frozen_dir.mkdir(parents=True, exist_ok=True)
    with append_lock(ledger_dir):
        for f in sorted(ledger_dir.glob("*.jsonl")):
            shutil.copyfile(f, frozen_dir / f.name)
        chunks, lines, digest = _scan_ledger_chunks(frozen_dir)
    return {"frozen_dir": frozen_dir, "chunks": chunks, "lines": lines,
            "input_digest": digest, "frozen_at": _iso()}


def ledger_input_digest(ledger_dir: str | Path) -> str:
    """Current (name, size, content) digest of the live ledger chunks.

    Same definition the freeze records as ``input.input_digest``, so a
    publish-time comparison against the frozen value is a true input
    recheck, not just a line count. Takes the append lock for the scan
    so the digest is a consistent committed prefix."""
    with append_lock(Path(ledger_dir)):
        return _scan_ledger_chunks(Path(ledger_dir))[2]


def ledger_lines(ledger_dir: str | Path) -> int:
    total = 0
    for f in sorted(Path(ledger_dir).glob("*.jsonl")):
        with f.open("rb") as fh:
            total += sum(1 for _ in fh)
    return total


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# ------------------------------------------------------------- publish

def current_pointer(derived_root: str | Path) -> dict | None:
    """Read the published pointer, returning ``None`` for an absent or
    malformed pointer.  Recovery treats malformed state as a conflict and
    therefore never guesses which package should win."""
    path = Path(derived_root) / "packages" / "current.json"
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def current_pointer_state(derived_root: str | Path) -> tuple[str, dict | None]:
    """Read ``current.json`` while distinguishing missing from corrupt.

    Recovery may safely create a missing pointer when its publish intent
    fences the predecessor, but a present malformed pointer is an
    ambiguous state and must never be overwritten by guessing.
    """
    path = Path(derived_root) / "packages" / "current.json"
    if not path.exists():
        return "missing", None
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "corrupt", None
    if not isinstance(value, dict):
        return "corrupt", None
    return "valid", value


def pointer_identity(pointer: dict | None) -> dict | None:
    """Keep only the stable fields used to fence a publish operation."""
    if not isinstance(pointer, dict):
        return None
    out = {}
    for key in ("package", "content_digest", "semantic_input_digest",
                "ledger_fingerprint", "event_count",
                "projection_state_hash"):
        if key in pointer:
            out[key] = pointer[key]
    return out or None


def _next_publish_revision(run_dir: Path, prefix: str) -> int:
    folder = run_dir / "publish-attempts"
    maximum = 0
    for path in folder.glob(f"{prefix}-*.json"):
        match = re.fullmatch(rf"{re.escape(prefix)}-(\d+)\.json",
                             path.name)
        if match:
            maximum = max(maximum, int(match.group(1)))
    return maximum + 1


def _publish_record_path(run_dir: Path, prefix: str, base_name: str,
                         body: dict) -> tuple[Path, dict]:
    """Choose the base record or a monotonic continuation revision."""
    base = run_dir / base_name
    if not base.exists():
        return base, {**body, "revision": 0, "record_path": base_name}
    try:
        existing = json.loads(base.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"{base_name} exists but is unreadable") from exc
    ignored = {"revision", "record_path", "recorded_at"}
    if isinstance(existing, dict) and all(
            existing.get(key) == value for key, value in body.items()
            if key not in ignored):
        return base, existing
    folder = run_dir / "publish-attempts"
    folder.mkdir(parents=True, exist_ok=True)
    revision = _next_publish_revision(run_dir, prefix)
    name = f"{prefix}-{revision:04d}.json"
    return folder / name, {**body, "revision": revision,
                           "record_path": f"publish-attempts/{name}"}


def persist_publish_intent(run_dir: str | Path, *, package: str,
                           content_digest: str,
                           previous_pointer: dict | None,
                           expected_input_digest: str,
                           provenance: dict | None = None,
                           receipt_id: str | None = None) -> dict:
    """Durably record the fenced intent before changing ``current.json``.

    The intent is immutable.  A retry for the same run may write the same
    document again, while a conflicting retry is rejected instead of
    silently changing the target or previous-pointer fence.
    """
    run_dir = Path(run_dir)
    body = {
        "schema_version": PUBLISH_INTENT_SCHEMA,
        "run_id": run_dir.name,
        "package": package,
        "content_digest": content_digest,
        "previous_pointer": pointer_identity(previous_pointer),
        "expected_input_digest": expected_input_digest,
        "provenance": dict(provenance or {}),
    }
    if receipt_id is not None:
        body["receipt_id"] = receipt_id
    path, record = _publish_record_path(
        run_dir, "intent", "PUBLISH_INTENT.json", body)
    if path.exists():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError("publish intent exists but is unreadable") from exc
        if isinstance(existing, dict):
            if all(existing.get(key) == value
                   for key, value in body.items()):
                return existing
            raise ValueError("publish intent conflict for this revision")
    atomic_write_text(path, json.dumps(record, ensure_ascii=False, indent=2))
    return record


def load_publish_intent(run_dir: str | Path) -> dict | None:
    candidates = [Path(run_dir) / "PUBLISH_INTENT.json"] + sorted(
        (Path(run_dir) / "publish-attempts").glob("intent-*.json"))
    valid: list[dict] = []
    for path in candidates:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(value, dict) or \
                value.get("schema_version") != PUBLISH_INTENT_SCHEMA:
            continue
        required = ("package", "content_digest", "expected_input_digest")
        if any(not isinstance(value.get(key), str) or not value[key]
               for key in required):
            continue
        if value.get("run_id") not in (None, Path(run_dir).name):
            continue
        if value.get("previous_pointer") is not None and \
                not isinstance(value.get("previous_pointer"), dict):
            continue
        if value.get("provenance") is not None and \
                not isinstance(value.get("provenance"), dict):
            continue
        valid.append(value)
    return max(valid, key=lambda value: int(value.get("revision", 0))) \
        if valid else None


def persist_publish_receipt(run_dir: str | Path, *, receipt_id: str,
                            payload: dict, actor: str = "deepdream",
                            recorded_at: str | None = None) -> dict:
    """Write an independent run receipt; it never touches the source ledger."""
    run_dir = Path(run_dir)
    body = {
        "schema_version": PUBLISH_RECEIPT_SCHEMA,
        "run_id": run_dir.name,
        "receipt_id": receipt_id,
        "kind": "publish_receipt",
        "actor": actor,
        "recorded_at": recorded_at or _iso(),
        "payload": dict(payload),
    }
    path, record = _publish_record_path(
        run_dir, "receipt", "publish_receipt.json", body)
    if path.exists():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError("publish receipt exists but is unreadable") from exc
        if isinstance(existing, dict):
            if existing.get("receipt_id") == receipt_id and \
                    existing.get("payload") == payload and \
                    existing.get("kind") == "publish_receipt":
                return existing
            raise ValueError("publish receipt conflict for this revision")
    atomic_write_text(path, json.dumps(record, ensure_ascii=False, indent=2))
    return record


def load_publish_receipt(run_dir: str | Path) -> dict | None:
    candidates = [Path(run_dir) / "publish_receipt.json"] + sorted(
        (Path(run_dir) / "publish-attempts").glob("receipt-*.json"))
    valid = _read_publish_receipts(candidates, Path(run_dir).name)
    return max(valid, key=lambda value: int(value.get("revision", 0))) \
        if valid else None


def _read_publish_receipts(candidates: list[Path], run_id: str) -> list[dict]:
    valid: list[dict] = []
    for path in candidates:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(value, dict) or \
                value.get("schema_version") != PUBLISH_RECEIPT_SCHEMA or \
                value.get("kind") != "publish_receipt" or \
                not isinstance(value.get("payload"), dict):
            continue
        receipt_id = value.get("receipt_id")
        if not isinstance(receipt_id, str) or not receipt_id:
            continue
        if value.get("run_id") not in (None, run_id):
            continue
        valid.append({**value, "record_path": value.get(
            "record_path", str(path.name)), "_path": str(path)})
    return valid


def load_publish_receipts(run_dir: str | Path) -> list[dict]:
    """Read every valid receipt revision for a run, oldest first."""
    run_dir = Path(run_dir)
    candidates = [run_dir / "publish_receipt.json"] + sorted(
        (run_dir / "publish-attempts").glob("receipt-*.json"))
    return sorted(_read_publish_receipts(candidates, run_dir.name),
                  key=lambda value: int(value.get("revision", 0)))


def _receipt_summary(receipt: dict | None, *, path: str | None = None,
                     source: str = "run-record") -> dict | None:
    """Return the stable/public portion of a run receipt.

    The payload is intentionally retained: it is the audit evidence needed
    to explain a publish, while the outer path/source fields tell readers
    whether it came from the new derived run record or a legacy ledger event.
    """
    if not isinstance(receipt, dict):
        return None
    out = {"schema_version": receipt.get("schema_version"),
           "receipt_id": receipt.get("receipt_id") or receipt.get("id"),
           "kind": receipt.get("kind", "publish_receipt"),
           "actor": receipt.get("actor"),
           "recorded_at": receipt.get("recorded_at") or receipt.get("ts"),
           "payload": dict(receipt.get("payload") or {}),
           "source": source}
    if path:
        out["path"] = path
    run_id = receipt.get("run_id")
    if run_id:
        out["run_id"] = run_id
    return out


def publish_receipt_records(derived_root: str | Path) -> list[dict]:
    """Read published independent run receipts in deterministic order.

    A receipt written before the intent/pointer transaction is only a
    pending record.  Expose it to acceptance audits after a COMMITTED mark,
    or when the pointer already proves that its target landed (the crash
    window between the pointer replace and COMMITTED).
    """
    root = runs_dir(derived_root)
    out: list[dict] = []
    if not root.is_dir():
        return out
    pointer_state, pointer = current_pointer_state(derived_root)
    for run_dir in sorted(root.iterdir()):
        if not run_dir.is_dir():
            continue
        receipts = load_publish_receipts(run_dir)
        if not receipts:
            continue
        marks = []
        mark = committed(run_dir)
        if isinstance(mark, dict):
            marks.append(mark)
        for marker in sorted((run_dir / "publish-attempts").glob(
                "commit-*.json")) if (run_dir / "publish-attempts").is_dir() else ():
            try:
                value = json.loads(marker.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if isinstance(value, dict):
                marks.append(value)
        committed_packages = set()
        for mark in marks:
            package = mark.get("package")
            if isinstance(package, str):
                committed_packages.add(package.removesuffix(".json"))
        for receipt in receipts:
            payload = receipt.get("payload") or {}
            package = payload.get("package") if isinstance(payload, dict) else None
            digest = payload.get("content_digest") if isinstance(payload, dict) else None
            package = (package.removesuffix(".json")
                       if isinstance(package, str) else package)
            committed_target = package in committed_packages
            pointer_target = (pointer_state == "valid"
                              and isinstance(package, str)
                              and isinstance(digest, str)
                              and publish_target_matches(
                                  pointer, package=package,
                                  content_digest=digest))
            if committed_target or pointer_target:
                public = {key: value for key, value in receipt.items()
                          if key != "_path"}
                out.append({**public, "run_id": run_dir.name,
                            "source": "run-record",
                            "path": str(receipt.get("_path"))})
    return out


def publish_target_matches(pointer: dict | None, *, package: str,
                           content_digest: str) -> bool:
    return isinstance(pointer, dict) and \
        pointer.get("package") in (package, f"{package}.json") and \
        pointer.get("content_digest") == content_digest


def pointer_matches(pointer: dict | None, expected: dict | None) -> bool:
    """Compare only fields that were present in the fenced pointer."""
    return pointer_identity(pointer) == pointer_identity(expected)

def mark_committed(run_dir: Path, *, package: str) -> None:
    """Durable commit mark right after the current.json flip.

    Recovery reads this to distinguish "crashed after publishing" from
    "crashed before publishing". Idempotent."""
    atomic_write_text(Path(run_dir) / "COMMITTED", json.dumps({
        "package": package, "at": _iso()}, ensure_ascii=False))


def committed(run_dir: Path) -> dict | None:
    try:
        data = json.loads((Path(run_dir) / "COMMITTED")
                          .read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


# ------------------------------------------------------------- archive

def _unique_history_dir(droot: Path) -> Path:
    """A fresh history/<stamp> directory; same-second runs uniquify.

    ``mkdir(exist_ok=False)`` makes the reservation itself the race
    arbitrator — safe even without the task lock."""
    stamp = _utc_now().astimezone().strftime("%Y%m%d-%H%M%S")
    history = Path(droot) / "history"
    history.mkdir(parents=True, exist_ok=True)
    n = 2
    while True:
        run = history / (stamp if n == 2 else f"{stamp}-{n}")
        try:
            run.mkdir(exist_ok=False)
            return run
        except FileExistsError:
            n += 1


def archive_run(frozen_dir: Path, droot: Path, pkg: dict,
                pkg_path: Path, md_path: Path, current_path: Path,
                l2_path: Path | None, *, run_id: str,
                task_type: str = "dream",
                extra_files: dict[str, Path] | None = None,
                publish_receipt: dict | None = None,
                publish_intent: dict | None = None,
                provenance: dict | None = None) -> Path:
    """Archive ONE RECORD PER RUN into <derived>/history/<ts>/.

    All three data sources — ledger chunks, SQLite projection, memory
    package/view — come from the SAME frozen input, so a concurrent
    append during the run can never produce a mixed snapshot. The
    manifest keeps every legacy field and adds task_type/run_id/status
    for the typed history listing. ``extra_files`` lands under
    ``audit/`` (DeepDream reports, diffs, sidecars)."""
    from ..replay import replay as replay_mod_run

    run = _unique_history_dir(droot)
    ledger_dst = run / "ledger"
    ledger_dst.mkdir(parents=True, exist_ok=True)
    chunks = []
    for f in sorted(Path(frozen_dir).glob("*.jsonl")):
        shutil.copyfile(f, ledger_dst / f.name)
        chunks.append(f.name)
    snapshot_chunks, snapshot_lines, snapshot_digest = _scan_ledger_chunks(
        ledger_dst)

    conn, _ = replay_mod_run(frozen_dir, run / "sqlite" / "memory.db")
    conn.close()

    mem_dst = run / "memory"
    mem_dst.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(pkg_path, mem_dst / pkg_path.name)
    shutil.copyfile(md_path, mem_dst / "Memory.md")
    shutil.copyfile(current_path, mem_dst / "current.json")
    if l2_path is not None:
        shutil.copyfile(l2_path, mem_dst / l2_path.name)
    # Run receipts/intents are durable backup inputs even when a caller
    # (notably the CLI rearchive path) only supplies the audit report files.
    # Add them automatically from the live run directory; an explicit
    # mapping still wins if it intentionally chooses another source.
    extras = dict(extra_files or {})
    source_run = runs_dir(droot) / run_id
    for name, source in (("publish-receipt.json",
                          source_run / "publish_receipt.json"),
                         ("publish-intent.json",
                          source_run / "PUBLISH_INTENT.json")):
        if name not in extras and source.is_file():
            extras[name] = source
    audit_names = []
    if extras:
        audit_dst = run / "audit"
        audit_dst.mkdir(parents=True, exist_ok=True)
        for name, src in sorted(extras.items()):
            target = audit_dst / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(Path(src), target)
            audit_names.append(name)

    # Publish metadata is a run concern.  Keep it in the backup manifest so
    # history viewers can explain how a package became current without
    # replaying (or mutating) the source ledger.  The full JSON documents are
    # also copied by callers into ``audit/`` when available.
    receipt_meta = _receipt_summary(
        publish_receipt,
        path=("audit/publish-receipt.json" if publish_receipt else None),
    )
    intent_meta = (dict(publish_intent) if isinstance(publish_intent, dict)
                   else None)
    if intent_meta is not None:
        intent_meta["path"] = "audit/publish-intent.json"
    provenance = dict(provenance or {})
    provenance.setdefault("run_id", run_id)
    provenance.setdefault("task_type", task_type)
    provenance.setdefault("ledger_input_digest", snapshot_digest)
    provenance.setdefault("ledger_lines", snapshot_lines)
    provenance.setdefault("event_count", snapshot_lines)
    event_count = (pkg.get("event_count")
                   if pkg.get("event_count") is not None
                   else provenance.get("event_count", snapshot_lines))
    ledger_fingerprint = (pkg.get("ledger_fingerprint")
                          if pkg.get("ledger_fingerprint") is not None
                          else provenance.get("ledger_fingerprint"))
    projection_state_hash = (pkg.get("projection_state_hash")
                             if pkg.get("projection_state_hash") is not None
                             else provenance.get("state_hash"))
    paths_mod.atomic_write_text(run / "manifest.json", json.dumps({
        "recorded_at": _iso(),
        "date": run.name[:8],
        "task_type": task_type,
        "run_id": run_id,
        "status": STATUS_COMPLETE,
        "runtime_version": RUNTIME_VERSION,
        "source_ledger_writes": 0,
        "ledger_fingerprint": ledger_fingerprint,
        "projection_state_hash": projection_state_hash,
        "semantic_input_digest": pkg.get("semantic_input_digest"),
        "event_count": event_count,
        "ledger_lines": snapshot_lines,
        "ledger_chunks": snapshot_chunks,
        # Full source snapshot identity is kept for concurrency/integrity
        # audits; it is deliberately separate from semantic package identity.
        "ledger_input_digest": snapshot_digest,
        "frozen_input_digest": snapshot_digest,
        "package": pkg["id"],
        "package_content_digest": pkg["content_digest"],
        "memory_db_sha256": file_sha256(run / "sqlite" / "memory.db"),
        "audit_files": [f"audit/{n}" for n in sorted(audit_names)],
        "publish_receipt": receipt_meta,
        "publish_intent": intent_meta,
        "receipt_event": (receipt_meta or {}).get("receipt_id"),
        "receipt_source": ((receipt_meta or {}).get("source")
                           if receipt_meta else None),
        "provenance": {
            "run_id": run_id,
            "task_type": task_type,
            "ledger_input_digest": snapshot_digest,
            "ledger_lines": snapshot_lines,
            "event_count": event_count,
            "ledger_fingerprint": ledger_fingerprint,
            "projection_state_hash": projection_state_hash,
            "source_ledger_writes": 0,
            "semantic_input_digest": pkg.get("semantic_input_digest"),
            "semantic_input_event_ids": provenance.get(
                "semantic_input_event_ids"),
            "publish_receipt": (receipt_meta or {}).get("receipt_id"),
        },
    }, ensure_ascii=False, indent=2))
    return run


def mark_archived(run_dir: Path, archive: Path) -> None:
    atomic_write_text(Path(run_dir) / "ARCHIVED", json.dumps({
        "archive": archive.name, "at": _iso()}, ensure_ascii=False))


# ------------------------------------------------------------- recovery

def recover_pending_runs(derived_root: str | Path, *, exclude_run_id: str | None = None) -> list[dict]:
    """Idempotently finish or fail runs left mid-flight by a crash.

    MUST be called while holding the task lock (a live task cannot be
    mid-flight then). For each stale run:
    - COMMITTED + finished archive dir → complete (crash between
      archive and manifest update);
    - COMMITTED, no archive             → backup-failed (published,
      backup missing — re-archive available);
    - no COMMITTED                      → failed, nothing was published
      (current.json never flipped; an orphan package file is inert).
    """
    root = runs_dir(derived_root)
    recovered: list[dict] = []
    if not root.is_dir():
        return recovered
    for run_dir in sorted(root.iterdir()):
        if run_dir.name == exclude_run_id:
            continue
        if not run_dir.is_dir():
            continue
        manifest = RunManifest(run_dir)
        doc = manifest.load()
        if not doc or doc.get("status") not in _LIVE_STATES:
            continue
        run_id = doc.get("run_id", run_dir.name)
        mark = committed(run_dir)
        if mark is not None:
            archived_marker = run_dir / "ARCHIVED"
            archive_ok = False
            archive_path = None
            if archived_marker.is_file():
                try:
                    name = json.loads(
                        archived_marker.read_text(encoding="utf-8")
                    ).get("archive", "")
                    candidate = Path(derived_root) / "history" / str(name)
                    if ((candidate / "manifest.json").is_file()
                            and (candidate / "memory" / "current.json")
                            .is_file()):
                        archive_ok = True
                        archive_path = str(candidate)
                except (OSError, ValueError, AttributeError):
                    archive_ok = False
            if archive_ok:
                manifest.set_status(
                    STATUS_COMPLETE, ended_at=_iso(), recovered=True,
                    recovery="archive finished before crash; marked"
                             " complete",
                    archive={"status": "ok", "path": archive_path,
                             "error": None})
                recovered.append({"run_id": run_id,
                                  "status": STATUS_COMPLETE})
            else:
                manifest.set_status(
                    STATUS_BACKUP_FAILED, ended_at=_iso(), recovered=True,
                    recovery="published before crash; archive missing",
                    archive={"status": "failed", "path": None,
                             "error": "interrupted before archive"})
                recovered.append({"run_id": run_id,
                                  "status": STATUS_BACKUP_FAILED})
        else:
            manifest.set_status(
                STATUS_FAILED, ended_at=_iso(), recovered=True,
                recovery="interrupted before publish — nothing was"
                         " published",
                failure={"stage": "publish",
                         "error": "interrupted before publish"})
            recovered.append({"run_id": run_id, "status": STATUS_FAILED})
    return recovered


def rearchive_run(derived_root: str | Path, run_id: str,
                  *, pkg_path: Path, md_path: Path, current_path: Path,
                  l2_path: Path | None, frozen_dir: Path,
                  pkg: dict, task_type: str = "dream",
                  extra_files: dict[str, Path] | None = None) -> Path:
    """补归档: build the missing archive for a backup-failed run.

    Must be called under the task lock. Marks the run complete when the
    archive lands."""
    root = runs_dir(derived_root)
    run_dir = root / run_id
    manifest = RunManifest(run_dir)
    doc = manifest.load()
    if not doc:
        raise ValueError(f"unknown run {run_id!r}")
    if doc.get("status") not in (STATUS_BACKUP_FAILED, STATUS_PUBLISHED):
        raise ValueError(
            f"run {run_id} is {doc.get('status')!r}; only backup-failed"
            " runs can be re-archived")
    archive = archive_run(frozen_dir, Path(derived_root), pkg,
                          pkg_path, md_path, current_path, l2_path,
                          run_id=run_id, task_type=task_type,
                          extra_files=extra_files,
                          publish_receipt=load_publish_receipt(run_dir),
                          publish_intent=load_publish_intent(run_dir),
                          provenance=(doc.get("input") or {}))
    mark_archived(run_dir, archive)
    manifest.set_status(STATUS_COMPLETE, ended_at=_iso(),
                        archive={"status": "ok",
                                 "path": str(archive), "error": None})
    return archive


# ------------------------------------------------------------- listing

def _started_sort_value(value) -> datetime:
    """Normalize a run's real start instant for deterministic ordering."""
    if not isinstance(value, str) or not value:
        return datetime.min.replace(tzinfo=UTC)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return datetime.min.replace(tzinfo=UTC)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)

def list_runs(derived_root: str | Path) -> list[dict]:
    """Summaries of every recorded run, newest first. Read-only."""
    root = runs_dir(derived_root)
    out: list[dict] = []
    if not root.is_dir():
        return out
    for run_dir in root.iterdir():
        if not run_dir.is_dir():
            continue
        doc = RunManifest(run_dir).load()
        if not doc:
            continue
        receipt = load_publish_receipt(run_dir)
        receipt_summary = _receipt_summary(
            receipt,
            path=str(run_dir / "publish_receipt.json")
            if receipt else None,
        )
        legacy_receipt_id = doc.get("legacy_publish_receipt_event")
        if not legacy_receipt_id and receipt is None:
            # ``publish_receipt_event`` was the pre-boundary manifest field;
            # retain it as a legacy reference when the run has no local
            # receipt file.  New runs keep this alias too, but the local
            # document above takes precedence and is marked run-record.
            legacy_receipt_id = doc.get("publish_receipt_event")
        intent = load_publish_intent(run_dir)
        receipt_path = None
        if receipt is not None:
            receipt_path = run_dir / receipt.get(
                "record_path", "publish_receipt.json")
        out.append({
            "run_id": doc.get("run_id", run_dir.name),
            "task_type": doc.get("task_type", "dream"),
            "mode": doc.get("mode"),
            "status": doc.get("status", "unknown"),
            "started_at": doc.get("started_at"),
            "ended_at": doc.get("ended_at"),
            "package": (doc.get("candidate") or {}).get("package"),
            "archive": (doc.get("archive") or {}).get("path"),
            "receipt_event": ((receipt_summary or {}).get("receipt_id")
                              or legacy_receipt_id),
            "receipt_source": (
                "run-record" if receipt_summary else
                ("legacy-ledger" if legacy_receipt_id else None)),
            "publish_receipt": receipt_summary,
            "publish_intent": intent,
        })
        if receipt_summary is not None:
            out[-1]["publish_receipt"]["path"] = str(receipt_path)
    out.sort(key=lambda record: (
        _started_sort_value(record.get("started_at")),
        str(record.get("run_id") or "")), reverse=True)
    return out
