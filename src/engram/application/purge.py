"""User-authorized physical purge (review §3.2 exception 2, 决策 53/ADR 0012).

Purge ERASES sensitive bytes from the ledger — the ONE sanctioned
physical rewrite of committed chunk bytes besides ``repair``. It is a
separate manual command by design: never an ordinary append, never
automatic, always audited.

Three erasure surfaces (决策 53):

1. **ledger chunks** — every line whose payload references a target id
   is physically removed; affected chunks are rewritten atomically and
   the per-line envelope hashes of SURVIVING lines stay untouched;
2. **derived snapshots** — the entire derived root (SQLite projection,
   checkpoint, Dream packages, vectors, rendered views) is wiped; it is
   rebuildable state and would otherwise leak purged text through the
   cache;
3. **attachments/assets** — asset refs live in derived artifacts today;
   registered external files are the operator's responsibility (the
   report lists them).

After the rewrite a ``purge_receipt`` journal event records WHEN, WHAT
ids, and WHAT categories were erased — never the content. The receipt
doubles as the parent-closure tombstone: surviving events may still
parent purged ids, and the receipt's recorded id set satisfies closure
exactly like the pre-migration external-parent allowlist.

Honest limits, stated up front: git history and every remote/backup
still contain the erased bytes — disposing of those is the operator's
git operation (history rewrite / backup destruction), out of engine
scope. The CLI prints this warning on every apply.
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

from .. import ledger as ledger_mod
from .. import paths as paths_mod
from ..domain.codec import canonical_json, event_hash
from ..domain.events import make_event_id

# payload fields that constitute a reference to a purge target
# ("digest" since r3: asset_attach and evidence_upsert carry asset
# digests — purging an asset must take its link lines with it, or the
# surviving links dangle and replay fails with no self-healing path)
_REFERENCE_FIELDS = ("memory_id", "target", "src", "dst", "evidence_id",
                     "evidence_ids", "memory_ids", "digest")


def _affected_digests(affected: list[tuple],
                      targets: frozenset[str]) -> list[str]:
    """Asset digests referenced by the lines being erased (PLAN §12:
    the purge dry-run must name every copy surface, starting with the
    managed objects themselves)."""
    digests: set[str] = set()
    for entry in affected:
        payload = entry[0].get("payload")
        if isinstance(payload, dict):
            digest = payload.get("digest")
            if isinstance(digest, str) and digest in targets:
                digests.add(digest)
    return sorted(digests)


def _references_target(payload: dict, targets: frozenset[str]) -> bool:
    for field in _REFERENCE_FIELDS:
        value = payload.get(field)
        if isinstance(value, str) and value in targets:
            return True
        if isinstance(value, list) and any(isinstance(v, str)
                                            and v in targets for v in value):
            return True
    evidence = payload.get("evidence_ids")
    if isinstance(evidence, list):
        for item in evidence:
            if isinstance(item, str) and item in targets:
                return True
    return False


def _affected(entries: list[tuple], targets: frozenset[str]) -> list[tuple]:
    """(event, chunk, line, offset) entries whose payload references a
    target — the lines that must physically disappear."""
    out = []
    for entry in entries:
        ev = entry[0]
        payload = ev.get("payload")
        if isinstance(payload, dict) and _references_target(payload, targets) \
                and ev.get("kind") != "purge_receipt":
            out.append(entry)
    return out


def _repair_touched_batches(entries: list[tuple],
                            affected: list[tuple]
                            ) -> tuple[list[tuple], set[str], dict[str, str]]:
    """Remove selected members without leaving a half-committed batch.

    Surviving member envelopes and the marker id stay stable, preserving every
    downstream parent edge.  The marker's new hash is recorded by the purge
    receipt so a later git union can deterministically keep the rewritten line.
    When no member survives, the marker itself is purged.
    """
    from ..domain.ordering import batch_digest

    removed = {entry[0]["id"] for entry in affected}
    touched: set[str] = set()
    events = [entry[0] for entry in entries]
    for entry in affected:
        payload = entry[0].get("payload") or {}
        batch_id = payload.get("batch_id")
        if isinstance(batch_id, str):
            touched.add(batch_id)
    replacements: dict[str, dict] = {}
    rewritten_hashes: dict[str, str] = {}
    for batch_id in sorted(touched):
        members = [ev for ev in events
                   if ev.get("kind") != "batch_commit"
                   and (ev.get("payload") or {}).get("batch_id") == batch_id]
        markers = [ev for ev in events
                   if ev.get("kind") == "batch_commit"
                   and (ev.get("payload") or {}).get("batch_id") == batch_id]
        if len(markers) != 1:
            raise ValueError(
                f"cannot purge member of unverifiable batch {batch_id!r}")
        survivors = [ev for ev in members if ev["id"] not in removed]
        marker = markers[0]
        if not survivors:
            removed.add(marker["id"])
            continue
        repaired = dict(marker)
        repaired["payload"] = {
            **marker["payload"], "count": len(survivors),
            "digest": batch_digest(survivors),
        }
        repaired["hash"] = event_hash(repaired)
        replacements[marker["id"]] = repaired
        rewritten_hashes[marker["id"]] = repaired["hash"]
    rewritten = []
    for entry in entries:
        ev, chunk, line, offset = entry
        replacement = replacements.get(ev["id"])
        if replacement is not None:
            rewritten.append((replacement, chunk, line, offset))
            continue
        if ev["id"] in removed:
            continue
        rewritten.append((ev, chunk, line, offset))
    return rewritten, removed, rewritten_hashes


def plan_purge(ledger_dir: Path, targets: list[str]) -> dict:
    """Dry-run report: what would be erased, where. Touches nothing."""
    ledger_dir = Path(ledger_dir)
    targets = frozenset(str(t) for t in targets if str(t).strip())
    if not targets:
        raise ValueError("purge needs at least one --target id")
    from . import outbox

    pending = outbox.inspect_rows(outbox.read_rows(ledger_dir), targets, _references_target)
    entries = list(ledger_mod.iter_ledger_entries(
        ledger_dir, tolerate_uncommitted_tail=False))
    affected = _affected(entries, targets)
    by_chunk: dict[str, int] = {}
    kinds: dict[str, int] = {}
    for ev, chunk, _line, _offset in affected:
        by_chunk[chunk] = by_chunk.get(chunk, 0) + 1
        kinds[ev["kind"]] = kinds.get(ev["kind"], 0) + 1
    derived = paths_mod.derived_root(ledger_dir)
    digests = _affected_digests(affected, targets)
    asset_objects = []
    for digest in digests:
        try:
            obj = paths_mod.object_path(ledger_dir, digest)
        except (TypeError, ValueError):
            continue                 # legacy external ref, no managed object
        if obj.is_file():
            asset_objects.append({"digest": digest, "path": str(obj),
                                  "byte_size": obj.stat().st_size})
    return {
        "targets": sorted(targets),
        "events": len(affected),
        "kinds": kinds,
        "chunks": sorted(by_chunk),
        "lines_per_chunk": by_chunk,
        "derived_root": str(derived),
        "adjudications_root": str(paths_mod.adjudications_dir(ledger_dir)),
        "outbox_root": str(paths_mod.outbox_root(ledger_dir)),
        "outbox_purge_plan": pending,
        "asset_digests": digests,
        "asset_objects": asset_objects,
        # copies the engine CANNOT reach — stated, never glossed over
        "uncontrollable_copies": [
            "git history and every remote of the ledger repository",
            "filesystem/backup copies of the assets root",
            "filesystem/backup copies of the local outbox and unselected legacy queue roots",
            "provider replicas outside the providers passed to --apply",
        ],
        "survivors_parenting_targets": _dangling_after(
            entries, affected, targets),
    }


def _dangling_after(entries: list[tuple], affected: list[tuple],
                    targets: frozenset[str]) -> int:
    """Surviving events that parent a purged line — the tombstone
    (purge_receipt) must cover exactly these."""
    removed_ids = {ev["id"] for ev, *_ in affected}
    count = 0
    for ev, *_ in entries:
        if ev["id"] in removed_ids:
            continue
        if any(p in removed_ids for p in ev.get("parents") or []):
            count += 1
    return count


def apply_purge(ledger_dir: Path, targets: list[str], *,
                actor: str = "operator", purge_assets: bool = False,
                providers: tuple = ()) -> dict:
    """Coordinate durable pending submissions before physical ledger erasure.

    Lock order matches candidate delivery: outbox, then ledger. Tombstones
    are durable before the first ledger rewrite, so interruption fails closed.
    Unclassifiable quarantined bodies are reported as uncovered, never erased
    speculatively or presented as successfully purged.

    ``purge_assets`` additionally erases local asset objects and asks the
    explicitly supplied providers to delete replicas, authorized by the purge
    receipt. Without that flag, asset bytes are only reported, never erased.
    """
    from . import candidates, outbox

    ledger_dir = Path(ledger_dir)
    with outbox.lock(ledger_dir), outbox.open_store(ledger_dir) as store:
        candidates._migrate_legacy(store, ledger_dir, None)
        planned = plan_purge(ledger_dir, targets)
        selected = frozenset(planned["targets"])
        pending = outbox.inspect_references(store, selected, _references_target)
        if not planned["events"] and not pending["matched"]:
            return {**planned, "applied": False,
                    "reason": "no event or pending submission references the targets",
                    "outbox_purge_report": {"cancelled": [], "uncovered": pending["uncovered"]}}
        store.block_targets(selected)
        outbox_report = outbox.erase_references(store, selected, _references_target)
        try:
            result = _apply_purge_ledger(ledger_dir, targets, actor=actor,
                                         purge_assets=purge_assets, providers=providers)
        except Exception as exc:
            exc.add_note("Outbox target tombstones persist; matching pending groups were cancelled. "
                         "Inspect the interrupted purge before retrying.")
            raise
        if outbox_report["cancelled"] and not result["applied"]:
            result.update(applied=True, reason="pending submissions cancelled; ledger unchanged")
        result["outbox_purge_report"] = outbox_report
        if outbox_report["uncovered"]:
            result["uncontrollable_copies"].append(
                "unclassifiable local outbox quarantine bodies (listed in outbox_purge_report)")
        return result


def _apply_purge_ledger(ledger_dir: Path, targets: list[str], *,
                       actor: str = "operator", purge_assets: bool = False,
                       providers: tuple = ()) -> dict:
    """Execute the purge: rewrite affected chunks under the append lock,
    append the audit receipt, wipe the derived root, re-verify.

    ``purge_assets`` (PLAN §12/P5) additionally erases the LOCAL object
    bytes of every affected digest and asks every passed provider to
    delete its replica — the receipt id is the explicit authorization
    each provider delete demands, and every result (or refusal) is
    reported in ``asset_purge_report``. Without the flag, objects are
    only reported (the ledger purge alone never silently eats files)."""
    ledger_dir = Path(ledger_dir)
    report = plan_purge(ledger_dir, targets)
    if not report["events"]:
        return {**report, "applied": False,
                "reason": "no event references the targets"}
    if ledger_mod.find_uncommitted_tail(ledger_dir) is not None:
        raise ValueError(
            "uncommitted tail present — run `engram repair --apply`"
            " before purging (purge refuses to rewrite a torn chunk)")

    with ledger_mod.append_lock(ledger_dir):
        entries = list(ledger_mod.iter_ledger_entries(
            ledger_dir, tolerate_uncommitted_tail=False))
        affected = _affected(entries, frozenset(report["targets"]))
        rewritten, removed_ids, rewritten_hashes = _repair_touched_batches(
            entries, affected)
        actual_kinds = dict(report["kinds"])
        marker_ids = removed_ids - {ev["id"] for ev, *_ in affected}
        if marker_ids:
            actual_kinds["batch_commit"] = (
                actual_kinds.get("batch_commit", 0) + len(marker_ids))

        # Build and fully replay the exact prospective ledger plus receipt
        # before the first destructive write.  This closes the old failure
        # window where chunk bytes were rewritten and receipt append was the
        # first place a dangling asset link was discovered.
        from ..domain.ordering import committed_events, heads_from_events
        from ..replay import preflight_append

        prospective = [ev for ev, *_ in rewritten]
        committed, _uncommitted = committed_events(prospective)
        receipt = {
            "id": make_event_id("purge_receipt"),
            "parents": heads_from_events(committed),
            "kind": "purge_receipt",
            "ts": ledger_mod.utc_now_iso(),
            "actor": actor,
            "payload": {
                "purged_ids": sorted(removed_ids),
                "categories": actual_kinds,
                "chunks_rewritten": sorted(report["lines_per_chunk"]),
                "rewritten_events": rewritten_hashes,
                "note": "physical erase; content not retained",
            },
        }
        preflight_append(prospective, [receipt])

        by_chunk: dict[str, list[str]] = {}
        for ev, chunk, _line, _offset in rewritten:
            by_chunk.setdefault(chunk, []).append(canonical_json(ev))
        for chunk, lines in sorted(by_chunk.items()):
            path = ledger_dir / chunk
            # atomic per-chunk rewrite: surviving lines verbatim (their
            # own envelope hashes are untouched), torn write impossible
            paths_mod.atomic_write_text(
                path, "".join(line + "\n" for line in lines))
        # chunks whose every line was purged disappear entirely
        for path in sorted(ledger_dir.glob("*.jsonl")):
            if path.name not in by_chunk:
                path.unlink()
        report = {**report, "applied": True, "erased": len(removed_ids),
                  "kinds": actual_kinds,
                  "batch_markers_rewritten": len(rewritten_hashes),
                  "rewritten_events": rewritten_hashes}

    # audit receipt as a NORMAL append (it takes the append lock itself;
    # the lock above is not reentrant). Parents resolve in-lock onto the
    # post-rewrite heads. The receipt records ids and categories only —
    # never content (决策 53).
    ledger_mod.append_events(ledger_dir, [receipt])
    report["receipt"] = receipt["id"]

    # surface 2 + 3: the whole derived root is rebuildable cache that
    # would leak purged text through the projection — wipe it
    derived = Path(report["derived_root"])
    if derived.is_dir():
        shutil.rmtree(derived, ignore_errors=True)
    # Verified AI adjudications are private derived records, but the normal
    # store lives beside the ledger rather than below ``.cache``.  Purging a
    # source member must remove those records too, otherwise a later Dream
    # could resurrect purged text from its reusable index.  The operation is
    # intentionally conservative: inspect every artifact and remove only
    # records that reference a target, retaining unrelated private history.
    private = paths_mod.adjudications_dir(ledger_dir)
    if private.is_dir() and private.resolve() != derived.resolve():
        for artifact in private.glob("adj-*.json"):
            try:
                doc = json.loads(artifact.read_text(encoding="utf-8"))
                semantic = doc.get("semantic_binding") or {}
                members = set(semantic.get("members") or [])
                if members.intersection(report["targets"]):
                    artifact.unlink()
            except (OSError, ValueError, TypeError):
                # A corrupt private artifact is not trusted or reused; leave
                # it for operator inspection rather than broad deletion.
                continue
        # The index is disposable and will be rebuilt from surviving files.
        index = paths_mod.derived_root(ledger_dir) / "adjudication-index.json"
        if index.is_file():
            index.unlink(missing_ok=True)

    # asset surface (P5, §12): with explicit --purge-assets the local
    # objects of every affected digest are erased and each provider is
    # asked to delete its replica under the receipt's authorization;
    # every refusal or failure is reported, never swallowed. The derived
    # wipe above already removed thumbnails/OCR/vectors.
    if purge_assets:
        deleted_local, provider_results = [], []
        for digest in report.get("asset_digests", []):
            try:
                obj = paths_mod.object_path(ledger_dir, digest)
            except (TypeError, ValueError):
                continue
            if obj.is_file():
                obj.unlink()
                deleted_local.append(digest)
        for provider in providers:
            for digest in report.get("asset_digests", []):
                try:
                    provider.delete(digest,
                                    authorization=f"purge:{report['receipt']}")
                    provider_results.append(
                        {"provider": getattr(provider, "name", "unnamed"),
                         "digest": digest, "deleted": True})
                except (OSError, ValueError) as exc:
                    provider_results.append(
                        {"provider": getattr(provider, "name", "unnamed"),
                         "digest": digest, "deleted": False,
                         "error": str(exc)})
        report["asset_purge_report"] = {
            "local_objects_deleted": deleted_local,
            "providers": provider_results,
            "uncontrolled": report["uncontrollable_copies"],
        }
    return report


# tombstone computation lives in domain.ordering.purged_ids_from — the
# shared basis for verify and append preflight closure allowlisting
