"""CLI shared helpers: output adapters, external-parent parsing, run-stats
rendering, and the resume preflight shared by the Dream/DeepDream commands."""
from __future__ import annotations

import json
from pathlib import Path

from .. import ledger as ledger_mod
from .. import paths as paths_mod


def ledger_heads(ledger_dir: Path) -> list[str]:
    """Event ids no other event references as a parent = current heads."""
    return ledger_mod.heads_from_events(
        ledger_mod.scan_events(Path(ledger_dir)))


def _print_json(obj, *, pretty: bool = False) -> None:
    print(json.dumps(obj, ensure_ascii=False, sort_keys=True,
                     indent=2 if pretty else None))


def _rejected(label: str, exc: Exception) -> None:
    raise SystemExit(f"{label} rejected: {exc}") from exc


def _external_parents(args) -> frozenset:
    return frozenset(p for chunk in args.external_parent
                     for p in chunk.split(",") if p.strip())


def _resume_preflight(ledger_dir: Path, derived_root: str | Path | None,
                      run_id: str, task_type: str, ai_config=None) -> dict:
    """Validate a continuation before starting a worker thread/process."""
    from engram_web.core.resume import get_resume_info

    return get_resume_info(ledger_dir, paths_mod.derived_root(
        ledger_dir, derived_root), run_id, task_type, ai_config=ai_config)


def _resume_preflight_checked(ledger_dir, derived_root, run_id, task_type,
                              ai_config):
    """preflight + the rejected-adapter both dream commands shared."""
    try:
        _resume_preflight(ledger_dir, derived_root, run_id, task_type,
                          ai_config)
    except (OSError, TypeError, ValueError) as exc:
        _rejected(f"{task_type} resume", exc)


def _print_run_stats(rep: dict, *, ledger_dir: Path | None = None,
                     derived_root: str | Path | None = None) -> None:
    """Print truthful run counters shared by Dream and DeepDream CLI output."""
    stats = rep.get("stats") or rep.get("metrics") or {}
    if not isinstance(stats, dict):
        stats = {}
    if not stats and ledger_dir is not None and rep.get("run_id"):
        try:
            from engram_web.core.run_flow import manifest_stats

            from .. import dream_runtime as _runtime
            droot = paths_mod.derived_root(ledger_dir, derived_root)
            doc = _runtime.RunManifest(
                _runtime.runs_dir(droot) / rep["run_id"]).load()
            stats = manifest_stats(doc)
        except (OSError, TypeError, ValueError):
            stats = {}

    def value(*keys, default="—"):
        for key in keys:
            item = stats.get(key)
            if item is not None:
                return item
        return default

    print("stats:   "
          f"ledger {value('ledger_lines')} · valid memories "
          f"{value('valid_memories', 'memories')} · candidates "
          f"{value('candidate_total', 'total_candidates', 'candidate_groups')}")
    print("         "
          f"verified {value('verified', 'verified_groups', 'completed')} · "
          f"reused {value('reused')} · restored {value('restored')} · "
          f"new verified {value('new_completed')} · pending "
          f"{value('pending_total', 'pending')} · over budget "
          f"{value('over_budget')}")
    print("         "
          f"source ledger writes {value('source_ledger_writes', default=0)} · "
          f"artifacts {value('artifact_count', 'artifacts')} · calls "
          f"{value('calls', 'request_attempts')} (success "
          f"{value('successful_calls', 'successful_responses')} · failed "
          f"{value('failed_calls', 'failed_attempts')} · retries "
          f"{value('retries')}) · tokens {value('tokens')}")
    durations = stats.get("stage_durations")
    if isinstance(durations, dict) and durations:
        print("         stage durations: " + ", ".join(
            f"{name} {seconds}s" for name, seconds in durations.items()))
    if stats.get("semantic_adjudication") is False or \
            stats.get("ai_enabled") is False or rep.get("mode") == "audit-only":
        print("         semantic adjudication: not performed")
    if rep.get("resume_run_id"):
        print(f"         continuation: {rep['resume_run_id']}")

