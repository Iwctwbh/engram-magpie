"""Read-only preview and explicit apply for one historical AI run.

Recovery is intentionally narrow.  It never calls a model, never edits the
source run/current pointer/ledger, and only writes verified content-addressed
adjudication artifacts plus their disposable index when ``apply=True``.
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

from .. import paths
from ..domain.codec import content_sha256
from ..fingerprints import memory_state_hash_of
from ..replay import replay
from .adjudication import validate_group_decision
from .ai_enhance import (
    FAIL_FALLBACK_PREFIX,
    OVERSIZE_FALLBACK_REASON,
)
from .artifacts import (
    AdjudicationStore,
    artifact_body,
)
from .runtime import RunManifest, runs_dir

HISTORICAL_RUN_ID = "dream-20260908-142257-360c59"
_RUN_ID = re.compile(r"^dream-\d{8}-\d{6}-[0-9a-f]{6}$")


def _read_json(path: Path, default=None):
    return paths.read_json_or(path, default)


def _run_dir(ledger_dir: Path, derived_root: str | Path | None,
             run_id: str) -> tuple[Path, Path]:
    if not _RUN_ID.fullmatch(str(run_id)):
        raise ValueError("invalid historical Dream run id")
    droot = paths.derived_root(ledger_dir, derived_root)
    root = runs_dir(droot).resolve()
    run = (root / str(run_id)).resolve()
    if run.parent != root or not run.is_dir():
        raise FileNotFoundError(f"historical run not found: {run_id}")
    return droot, run


def _tree_digest(root: Path) -> str:
    h = hashlib.sha256()
    if not root.exists():
        return "sha256:" + h.hexdigest()
    if root.is_file():
        data = root.read_bytes()
        h.update(root.name.encode("utf-8")); h.update(b"\x00")
        h.update(str(len(data)).encode("ascii")); h.update(b"\x00")
        h.update(data)
        return "sha256:" + h.hexdigest()
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        rel = path.relative_to(root).as_posix()
        paths.digest_update_file(h, rel, path.read_bytes())
    return "sha256:" + h.hexdigest()


def _request_from_run(run: Path, droot: Path) -> tuple[dict | None, str]:
    request_path = run / "ai-request.json"
    request = _read_json(request_path)
    if isinstance(request, dict) and isinstance(request.get("items"), list):
        expected = content_sha256({
            k: v for k, v in request.items()
            if k not in ("request_digest", "response_schema")
        })
        if request.get("request_digest") != expected:
            return None, "run-request-digest-mismatch"
        package_name = request.get("package")
        if isinstance(package_name, str) and re.fullmatch(
                r"baseline-[0-9a-f]{12}", package_name):
            package_path = droot / "packages" / f"{package_name}.json"
            if package_path.is_file():
                package = _read_json(package_path)
                body = {k: v for k, v in (package if isinstance(package, dict)
                                          else {}).items()
                        if k not in ("id", "content_digest")}
                package_digest = content_sha256(body)
                if not isinstance(package, dict) or \
                        package.get("id") != package_name or \
                        package.get("content_digest") != package_digest or \
                        request.get("package_content_digest") != package_digest:
                    return None, "run-request-package-digest-mismatch"
        return request, "run-request"
    # Pre-P0 failed runs did not persist their request.  A currently pointed
    # L2 request is usable only as a candidate context after every member and
    # state hash is compared against the run's frozen ledger below.
    pointer = _read_json(droot / "packages" / "current.json")
    if not isinstance(pointer, dict):
        return None, "missing-request-and-current-pointer"
    name = pointer.get("package")
    if not isinstance(name, str) or not re.fullmatch(
            r"baseline-[0-9a-f]{12}\.json", name):
        return None, "invalid-current-pointer"
    package_path = droot / "packages" / name
    package = _read_json(package_path)
    if not isinstance(package, dict):
        return None, "current-package-unreadable"
    body = {k: v for k, v in package.items()
            if k not in ("id", "content_digest")}
    package_digest = content_sha256(body)
    if package.get("content_digest") != package_digest or \
            package.get("id") != "baseline-" + package_digest[7:19] or \
            pointer.get("content_digest") != package_digest:
        return None, "current-package-digest-mismatch"
    request = _read_json(droot / "packages" /
                         (Path(name).stem + ".l2-request.json"))
    if not isinstance(request, dict) or not isinstance(request.get("items"), list):
        return None, "missing-current-l2-request"
    if request.get("package") != package.get("id") or \
            request.get("package_content_digest") != package_digest:
        return None, "current-request-package-mismatch"
    if request.get("request_version") == 2:
        expected = content_sha256({
            k: v for k, v in request.items()
            if k not in ("request_digest", "response_schema")
        })
        if request.get("request_digest") != expected:
            return None, "current-request-digest-mismatch"
    return request, "current-request-fallback"


def _successful_calls(run: Path) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    path = run / "ai-calls.jsonl"
    if not path.is_file():
        return out
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        response = rec.get("response") if rec.get("ok") else None
        if isinstance(response, dict) and isinstance(response.get("item_id"), str):
            out.setdefault(response["item_id"], []).append(rec)
    return out


def _attempts_for(calls: dict[str, list[dict]], item_id: str) -> list[dict]:
    entries = []
    for rec in calls.get(item_id, []):
        entries.append({
            "attempt_id": rec.get("attempt_id"),
            "attempt": rec.get("attempt"),
            "retry": rec.get("retry", 0),
            "ok": bool(rec.get("ok")),
            "category": rec.get("category", "success"),
            "status_code": rec.get("status_code"),
            "retry_after": rec.get("retry_after"),
            "seconds": rec.get("seconds"),
            "usage": rec.get("usage") or {"unknown": True},
        })
    return entries


def _context_from_frozen(frozen: Path) -> dict:
    conn, _meta = replay(frozen)
    try:
        rows = {}
        for row in conn.execute(
                "SELECT memory_id,text,level,status,source,scope,type,semantic_key,"
                "valid_from,valid_until,confidence FROM memory_nodes"):
            mid, text, level, status, source, scope, mtype, semantic, vf, vu, confidence = row
            rows[mid] = {
                "id": mid, "text": text, "level": level, "status": status,
                "source": source, "scope": scope, "type": mtype,
                "semantic_key": semantic, "valid_from": vf,
                "valid_until": vu, "confidence": confidence,
            }
        return rows
    finally:
        conn.close()


def _state_hash(row: dict) -> str:
    return memory_state_hash_of(row)


def _strategy_for(run: Path, manifest: dict, calls: dict[str, list[dict]],
                  *, require_complete: bool) -> tuple[dict | None, list[str]]:
    binding = ((manifest.get("ai") or {}).get("strategy_binding") or
               (manifest.get("ai") or {}).get("binding"))
    missing: list[str] = []
    if isinstance(binding, dict):
        required = ("model", "model_version", "connection_id",
                    "endpoint_identity", "generation", "prompt_digest",
                    "review_prompt_digest", "adjudication_version",
                    "validator_version", "policy_digest")
        missing = [key for key in required
                   if key not in binding or
                   (key != "generation" and not binding.get(key))]
        if not isinstance(binding.get("generation"), dict):
            missing.append("generation")
        first = next((rec for values in calls.values() for rec in values), None)
        if first:
            if binding.get("model") != first.get("model"):
                missing.append("model-call-mismatch")
            url = str(first.get("url") or "").rstrip("/")
            endpoint = content_sha256({"base_url": url})
            if binding.get("endpoint_identity") != endpoint:
                missing.append("endpoint_identity-mismatch")
            prompt = ((first.get("messages") or [{}])[0].get("content")
                      if isinstance(first.get("messages"), list) else None)
            if prompt:
                prompt_digest = content_sha256(prompt)
                if binding.get("prompt_digest") != prompt_digest:
                    missing.append("prompt_digest-mismatch")
        return (binding if not (require_complete and missing) else None), missing
    # Legacy runs expose model and URL/prompt in the audit log, but not a
    # complete generation/review policy.  Report that explicitly instead of
    # manufacturing values that would permit unsafe future reuse.
    ai = manifest.get("ai") or {}
    model = ai.get("model")
    first = next((rec for values in calls.values() for rec in values), None)
    if not model:
        missing.append("model")
    if not first:
        missing.extend(["connection_id", "prompt_digest", "review_prompt_digest"])
    else:
        if not first.get("url"):
            missing.append("connection_id")
        if not (first.get("messages") or [{}])[0].get("content"):
            missing.append("prompt_digest")
        missing.extend(["model_version", "generation", "review_prompt_digest",
                        "validator_version", "policy_digest"])
    if require_complete:
        return None, sorted(set(missing))
    # Used only for diagnostics; this object is never applied as a reusable
    # strategy when the binding is incomplete.
    return {
        "model": model or "",
        "model_version": "",
        "connection_id": "",
        "endpoint_identity": "",
        "generation": {}, "prompt_digest": "",
        "review_prompt_digest": "",
        "adjudication_version": "", "validator_version": "",
        "policy_digest": "",
    }, sorted(set(missing))


def _item_status(item: dict, decision: dict, *, row_context: dict,
                 call_entries: list[dict], strategy_missing: list[str],
                 source_kind: str) -> tuple[str, str]:
    members = item.get("members") or []
    if not members or any(mid not in row_context for mid in members):
        return "mismatched", "one or more members are absent from frozen input"
    for mid in members:
        row = row_context[mid]
        if item.get("texts", {}).get(mid) != row["text"]:
            return "mismatched", f"source text changed for {mid}"
        expected = (item.get("membership_state_hashes") or {}).get(mid)
        if not expected or expected != _state_hash(row):
            return "mismatched", f"membership state changed for {mid}"
    if source_kind == "current-request-fallback":
        # The package request came from a later run.  Matching hashes above
        # proves member state, but the old run's exact readings/validity and
        # strategy still need provenance; only a complete strategy can pass.
        pass
    if strategy_missing:
        return "insufficient_context", "legacy binding missing: " + ", ".join(strategy_missing)
    if not call_entries:
        return "insufficient_context", "no successful, item-bound model response"
    try:
        validate_group_decision(item, decision)
    except (TypeError, ValueError) as exc:
        return "validation_failed", str(exc)
    return "accepted", "validated against frozen member context"


def _load_decisions(run: Path) -> list[dict]:
    doc = _read_json(run / "ai-response.json", {})
    if not isinstance(doc, dict) or not isinstance(doc.get("decisions"), list):
        return []
    return [d for d in doc["decisions"] if isinstance(d, dict)]


def recover_historical_run(ledger_dir: str | Path, run_id: str = HISTORICAL_RUN_ID,
                           *, derived_root: str | Path | None = None,
                           artifact_root: str | Path | None = None,
                           apply: bool = False) -> dict:
    """Preview or apply recovery for the explicitly selected failed run."""
    ledger_dir = Path(ledger_dir)
    droot, run = _run_dir(ledger_dir, derived_root, run_id)
    manifest = RunManifest(run).load()
    if manifest.get("task_type", "dream") != "dream":
        raise ValueError("historical recovery accepts Dream runs only")
    request, source_kind = _request_from_run(run, droot)
    frozen = run / "frozen" / "ledger"
    row_context = _context_from_frozen(frozen) if frozen.is_dir() else {}
    calls = _successful_calls(run)
    decisions = _load_decisions(run)
    decision_by_id = {d.get("item_id"): d for d in decisions}
    strategy, strategy_missing = _strategy_for(
        run, manifest, calls, require_complete=True)
    store = AdjudicationStore(
        frozen, droot,
        root=artifact_root or paths.adjudications_dir(ledger_dir, derived_root))
    # Preserve exact snapshots so callers can prove preview/apply did not
    # mutate the source run/current pointer/ledger.
    before = {
        "ledger": _tree_digest(ledger_dir),
        "run": _tree_digest(run),
        "current": _tree_digest(droot / "packages" / "current.json"),
        "index": _tree_digest(droot / "adjudication-index.json"),
    }
    items_report: list[dict] = []
    accepted: list[dict] = []
    counts = {
        "candidates": len(decisions), "accepted": 0, "duplicate": 0,
        "placeholder": 0, "mismatched": 0, "validation_failed": 0,
        "insufficient_context": 0, "evidence_insufficient": 0,
        "rejected": 0,
    }
    if request is None:
        counts["insufficient_context"] = len(decisions)
        counts["evidence_insufficient"] = len(decisions)
        return {
            "run_id": run_id, "mode": "apply" if apply else "preview",
            "read_only": not apply, "request_source": source_kind,
            "counts": counts, "items": [],
            "strategy_missing": strategy_missing or ["request"],
            "before": before, "after": before,
            "writes": {"artifacts": 0, "index": False},
            "source_ledger_unchanged": True,
        }

    # The response's package/request identifiers can differ from the current
    # package when a failed run predates a later publication.  Group identity,
    # member texts and state hashes are the actual matching gate.
    request_items = {i.get("item_id"): i for i in request.get("items", [])
                     if isinstance(i, dict) and i.get("item_id")}
    for item_id, decision in sorted(decision_by_id.items()):
        item = request_items.get(item_id)
        if item is None:
            status, reason = "mismatched", "response item is absent from request"
        else:
            # Any explicit stop/failure/over-budget outcome is never a
            # salvage candidate.  Legacy responses have no outcome, so the
            # presence of an item-bound successful call is required below.
            outcome = decision.get("outcome")
            if outcome in {"not_started", "retry", "over_budget",
                            "review_rejected", "validation_rejected"} or \
                    str(decision.get("reason", "")).startswith(FAIL_FALLBACK_PREFIX) or \
                    str(decision.get("reason", "")) == OVERSIZE_FALLBACK_REASON:
                status, reason = "placeholder", "run recorded a pending/failure outcome"
            else:
                status, reason = _item_status(
                    item, decision, row_context=row_context,
                    call_entries=calls.get(item_id, []),
                    strategy_missing=strategy_missing,
                    source_kind=source_kind)
        record = {"item_id": item_id, "status": status, "reason": reason}
        if status == "accepted" and item is not None and strategy is not None:
            decision_clean = {k: v for k, v in decision.items()
                              if k in {"item_id", "action", "reason",
                                       "evidence_member_ids",
                                       "synthesized_text", "content_review"}}
            strategy_clean = strategy
            try:
                checked = validate_group_decision(item, decision_clean)["decision"]
                artifact = artifact_body(
                    source_run_id=run_id, item=item, decision=checked,
                    strategy=strategy_clean,
                    attempts=_attempts_for(calls, item_id),
                    source="historical-recovery")
                record["artifact_id"] = artifact["artifact_id"]
                existing = store.find(item, strategy_clean, rebuild=apply)
                if existing is not None:
                    record["status"] = "duplicate"
                    record["reason"] = "identical verified artifact already exists"
                    counts["duplicate"] += 1
                else:
                    accepted.append(artifact)
                    counts["accepted"] += 1
            except (TypeError, ValueError) as exc:
                record["status"] = "validation_failed"
                record["reason"] = str(exc)
                counts["validation_failed"] += 1
        else:
            if status == "placeholder":
                counts["placeholder"] += 1
            elif status == "insufficient_context":
                counts["insufficient_context"] += 1
                counts["evidence_insufficient"] += 1
            elif status == "mismatched":
                counts["mismatched"] += 1
            elif status in counts:
                counts[status] += 1
        items_report.append(record)

    if apply:
        for artifact in accepted:
            store.save_verified(artifact)
    after = {
        "ledger": _tree_digest(ledger_dir),
        "run": _tree_digest(run),
        "current": _tree_digest(droot / "packages" / "current.json"),
        "index": _tree_digest(droot / "adjudication-index.json"),
    }
    return {
        "run_id": run_id, "mode": "apply" if apply else "preview",
        "read_only": not apply, "request_source": source_kind,
        "counts": counts, "items": items_report,
        "strategy_missing": strategy_missing,
        "before": before, "after": after,
        "writes": {"artifacts": len(accepted) if apply else 0,
                    "index": before["index"] != after["index"]},
        "source_ledger_unchanged": before["ledger"] == after["ledger"],
    }


def preview_historical_run(*args, **kwargs) -> dict:
    kwargs["apply"] = False
    return recover_historical_run(*args, **kwargs)


def apply_historical_recovery(*args, **kwargs) -> dict:
    kwargs["apply"] = True
    return recover_historical_run(*args, **kwargs)


# Short aliases for CLI/integration callers.
preview = preview_historical_run
apply = apply_historical_recovery
