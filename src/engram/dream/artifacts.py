"""Private, immutable storage for verified AI adjudication results.

The source ledger remains the authority for memory state.  An adjudication
artifact is a private, content-addressed record of a *derived* model result;
the small index beside the derived root is disposable and can be rebuilt by
scanning the private artifact directory.

This module deliberately has no HTTP or model dependency.  It is shared by
live Dream/DeepDream processing and the historical recovery preview/apply
path so that recovery cannot quietly invent a less strict reuse contract.
"""
from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .. import paths
from ..domain.codec import canonical_json, content_sha256

ARTIFACT_SCHEMA = "ai-adjudication/2"
INDEX_SCHEMA = "ai-adjudication-index/1"
ARTIFACT_PREFIX = "adj-"
INDEX_NAME = "adjudication-index.json"


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def _canonical(value: Any) -> str:
    return canonical_json(value)


def _sha(value: Any) -> str:
    return content_sha256(value)


def _safe_id(value: str) -> bool:
    return isinstance(value, str) and value.startswith(ARTIFACT_PREFIX) \
        and len(value) == len(ARTIFACT_PREFIX) + 16 \
        and all(c in "0123456789abcdef" for c in value[len(ARTIFACT_PREFIX):])


def index_path(derived_root: str | Path) -> Path:
    """The rebuildable lookup index (never the private source of truth)."""
    return Path(derived_root) / INDEX_NAME


def artifact_root(ledger_dir: str | Path, derived_root: str | Path | None = None,
                  override: str | Path | None = None) -> Path:
    """Resolve the private artifact directory.

    With an explicit derived root we keep test/scratch runs isolated below
    that root.  The normal path stores artifacts beside the private ledger
    hub (``<memory-root>/adjudications``), while the derived root keeps only
    the disposable index.  In both cases no path is accepted from an
    artifact's JSON itself.
    """
    if override is not None:
        return Path(override).resolve()
    if derived_root is not None:
        return (Path(derived_root) / "adjudications").resolve()
    ledger = Path(ledger_dir).resolve()
    return (ledger.parent / "adjudications").resolve()


def strategy_binding(config: dict, *, prompt: str, review_prompt: str,
                     adjudication_version: str, validator_version: str,
                     generation: dict | None = None) -> dict:
    """Return the stable model/prompt policy identity used in reuse keys.

    API keys are intentionally excluded.  A connection id, endpoint identity
    and model are retained so switching providers or deployments invalidates
    a prior judgment.  ``generation`` is copied and canonicalized rather than
    inferred from human-readable reasons.
    """
    base_url = str(config.get("base_url") or "").rstrip("/")
    connection_id = config.get("connection_id") or config.get("connection")
    if not connection_id:
        connection_id = _sha({"base_url": base_url})[7:23]
    model = str(config.get("model") or "")
    model_version = config.get("model_version") or model
    generation = dict(generation or config.get("generation") or {})
    return {
        "model": model,
        "model_version": str(model_version),
        "connection_id": str(connection_id),
        "endpoint_identity": _sha({"base_url": base_url}),
        "generation": generation,
        "prompt_digest": _sha(prompt),
        "review_prompt_digest": _sha(review_prompt),
        "adjudication_version": adjudication_version,
        "validator_version": validator_version,
        "policy_digest": _sha({
            "prompt": prompt,
            "review_prompt": review_prompt,
            "adjudication_version": adjudication_version,
            "validator_version": validator_version,
            "generation": generation,
        }),
    }


def semantic_binding(item: dict) -> dict:
    """Copy all input context that can alter a group's meaning.

    The member texts are retained in the private artifact for later audit;
    hashes make matching explicit and cheap.  Readings, validity and content
    anchors are part of the binding because the same text can be presented
    under a different evidence or time context.
    """
    members = sorted(str(m) for m in (item.get("members") or []))
    texts = item.get("texts") or {}
    texts = {m: texts.get(m) for m in members}
    validity = item.get("validity") or {}
    state_hashes = item.get("membership_state_hashes") or {}
    evidence_context = item.get("evidence_context")
    if not isinstance(evidence_context, list):
        # Legacy requests only carried cosine readings. Keep that data for
        # audit compatibility, but mark it incomplete so it cannot be
        # reused as if it contained evidence closure.
        evidence_context = item.get("readings") or []
    relationship_context = item.get("relationship_context")
    if not isinstance(relationship_context, list):
        relationship_context = []
    return {
        "binding_version": "semantic-context/1"
        if "evidence_context" in item and
        "relationship_context" in item else "legacy-readings/1",
        "group_id": item.get("item_id"),
        "members": members,
        "texts": texts,
        "text_digests": {m: _sha(texts.get(m)) for m in members},
        "membership_state_hashes": {
            m: state_hashes.get(m) for m in members
        },
        "validity": {m: validity.get(m) for m in members},
        "evidence_context": evidence_context,
        "relationship_context": relationship_context,
        "time_window_advisory": item.get("time_window_advisory"),
        "content_anchors": item.get("content_anchors") or {},
    }


def reuse_key(semantic: dict, strategy: dict) -> str:
    return _sha({"semantic": semantic, "strategy": strategy})


def output_summary(decision: dict) -> dict:
    return {
        "action": decision.get("action"),
        "reason_digest": _sha(decision.get("reason")),
        "synthesized_text_digest": _sha(decision.get("synthesized_text"))
        if decision.get("synthesized_text") is not None else None,
        "evidence_member_ids": sorted(decision.get("evidence_member_ids") or []),
    }


def artifact_body(*, source_run_id: str, item: dict, decision: dict,
                  strategy: dict, attempts: Iterable[dict],
                  outcome: str = "adjudicated", source: str = "live",
                  created_at: str | None = None) -> dict:
    semantic = semantic_binding(item)
    body = {
        "schema_version": ARTIFACT_SCHEMA,
        "source_run_id": str(source_run_id),
        "group_id": item.get("item_id"),
        "created_at": created_at or _now(),
        "semantic_binding": semantic,
        "strategy_binding": strategy,
        "reuse_key": reuse_key(semantic, strategy),
        "decision": decision,
        "outcome": outcome,
        "source": source,
        "attempts": list(attempts),
        "validation": {
            "status": "verified",
            "validator_version": strategy.get("validator_version"),
            "output_summary": output_summary(decision),
        },
    }
    body_digest = _sha(body)
    body["artifact_digest"] = body_digest
    body["artifact_id"] = ARTIFACT_PREFIX + body_digest[7:23]
    return body


def verify_artifact(doc: dict, *, expected_path: Path | None = None) -> tuple[bool, str]:
    """Verify schema, content digest and path identity before reuse."""
    if not isinstance(doc, dict):
        return False, "artifact is not an object"
    if doc.get("schema_version") != ARTIFACT_SCHEMA:
        return False, "unsupported artifact schema"
    artifact_id = doc.get("artifact_id")
    if not _safe_id(artifact_id):
        return False, "invalid artifact id"
    if expected_path is not None and expected_path.name != artifact_id + ".json":
        return False, "artifact path/id mismatch"
    recorded = doc.get("artifact_digest")
    body = {k: v for k, v in doc.items()
            if k not in ("artifact_id", "artifact_digest")}
    actual = _sha(body)
    if recorded != actual or artifact_id != ARTIFACT_PREFIX + actual[7:23]:
        return False, "artifact digest mismatch"
    semantic = doc.get("semantic_binding")
    strategy = doc.get("strategy_binding")
    decision = doc.get("decision")
    if not isinstance(semantic, dict) or not isinstance(strategy, dict) \
            or not isinstance(decision, dict):
        return False, "artifact missing binding or decision"
    if doc.get("reuse_key") != reuse_key(semantic, strategy):
        return False, "artifact reuse key mismatch"
    if doc.get("outcome") != "adjudicated":
        return False, "artifact outcome is not reusable"
    if (doc.get("validation") or {}).get("status") != "verified":
        return False, "artifact is not verified"
    return True, "ok"


def has_complete_semantic_binding(doc: dict) -> bool:
    """Return whether a valid artifact has the complete reuse context.

    Older artifacts remain readable and retained, but a record that only
    contains text/readings cannot safely be reused after evidence or graph
    state changes. Do not manufacture the missing context during migration.
    """
    semantic = doc.get("semantic_binding") if isinstance(doc, dict) else None
    return isinstance(semantic, dict) and \
        semantic.get("binding_version") == "semantic-context/1" and \
        isinstance(semantic.get("evidence_context"), list) and \
        isinstance(semantic.get("relationship_context"), list) and \
        isinstance(semantic.get("validity"), dict) and \
        isinstance(semantic.get("membership_state_hashes"), dict)


class AdjudicationStore:
    """Content-addressed artifact store with a disposable derived index."""

    def __init__(self, ledger_dir: str | Path, derived_root: str | Path,
                 *, root: str | Path | None = None):
        self.derived_root = Path(derived_root).resolve()
        self.root = artifact_root(ledger_dir, self.derived_root, root)
        # New runs write to the persistent hub path. The old cache location
        # remains a read-only compatibility source for existing paid work.
        legacy = (self.derived_root / "adjudications").resolve()
        self.roots = [self.root]
        if legacy != self.root:
            self.roots.append(legacy)
        self.index = index_path(self.derived_root)

    def _path(self, artifact_id: str) -> Path:
        if not _safe_id(artifact_id):
            raise ValueError("invalid artifact id")
        return self.root / (artifact_id + ".json")

    def _find_path(self, artifact_id: str) -> Path:
        if not _safe_id(artifact_id):
            raise ValueError("invalid artifact id")
        for root in self.roots:
            path = root / (artifact_id + ".json")
            if path.is_file():
                return path
        return self._path(artifact_id)

    def save(self, doc: dict) -> tuple[Path, bool]:
        ok, reason = verify_artifact(doc)
        if not ok:
            raise ValueError("refusing unverified artifact: " + reason)
        self.root.mkdir(parents=True, exist_ok=True)
        path = self._path(doc["artifact_id"])
        encoded = json.dumps(doc, ensure_ascii=False, indent=2)
        if path.is_file():
            existing = json.loads(path.read_text(encoding="utf-8"))
            valid, reason = verify_artifact(existing, expected_path=path)
            if not valid or existing != doc:
                raise ValueError("content-addressed artifact conflict: " + reason)
            return path, False
        paths.atomic_write_text(path, encoded)
        return path, True

    def _iter_verified(self, *, reusable_only: bool = False):
        seen: set[str] = set()
        for root in self.roots:
            if not root.is_dir():
                continue
            for path in sorted(root.glob(ARTIFACT_PREFIX + "*.json")):
                if path.name in seen:
                    continue
                try:
                    doc = json.loads(path.read_text(encoding="utf-8"))
                    valid, _reason = verify_artifact(doc, expected_path=path)
                except (OSError, ValueError, TypeError):
                    valid = False
                    doc = None
                if valid and (not reusable_only or
                              has_complete_semantic_binding(doc)):
                    seen.add(path.name)
                    yield path, doc

    def rebuild_index(self) -> dict:
        rows: dict[str, list[str]] = {}
        for _path, doc in self._iter_verified(reusable_only=True) or ():
            rows.setdefault(doc["reuse_key"], []).append(doc["artifact_id"])
        for ids in rows.values():
            ids.sort()
        index = {"schema_version": INDEX_SCHEMA, "artifacts": rows,
                 "rebuilt_at": _now()}
        self.derived_root.mkdir(parents=True, exist_ok=True)
        paths.atomic_write_text(self.index,
                                json.dumps(index, ensure_ascii=False, indent=2))
        return index

    def _read_index(self, *, rebuild: bool = True) -> dict:
        try:
            data = json.loads(self.index.read_text(encoding="utf-8"))
            if data.get("schema_version") == INDEX_SCHEMA \
                    and isinstance(data.get("artifacts"), dict):
                return data
        except (OSError, ValueError, AttributeError):
            pass
        if not rebuild:
            return {"schema_version": INDEX_SCHEMA, "artifacts": {}}
        return self.rebuild_index()

    def find(self, item: dict, strategy: dict, *, rebuild: bool = True,
             source_run_id: str | None = None,
             diagnostics: dict | None = None):
        semantic = semantic_binding(item)
        key = reuse_key(semantic, strategy)
        index = self._read_index(rebuild=rebuild)
        ids = list(index.get("artifacts", {}).get(key, []))
        candidates = []
        for artifact_id in sorted(ids):
            try:
                path = self._find_path(artifact_id)
                doc = json.loads(path.read_text(encoding="utf-8"))
                valid, _reason = verify_artifact(doc, expected_path=path)
            except (OSError, ValueError, TypeError):
                valid = False
                doc = None
            if valid and has_complete_semantic_binding(doc) and \
                    doc.get("reuse_key") == key and \
                    (source_run_id is None or
                     doc.get("source_run_id") == source_run_id):
                candidates.append(doc)
        if not candidates:
            # An index can be stale after a crash.  A preview scans in
            # memory and never creates/replaces the disposable index;
            # normal processing rebuilds it once a key is absent.
            if ids:
                return None
            source = (self.rebuild_index().get("artifacts", {}).get(key, [])
                      if rebuild else
                      [doc["artifact_id"] for _path, doc in
                       (self._iter_verified(reusable_only=True) or ())
                       if doc.get("reuse_key") == key and
                       (source_run_id is None or
                        doc.get("source_run_id") == source_run_id)])
            for artifact_id in source:
                try:
                    path = self._find_path(artifact_id)
                    doc = json.loads(path.read_text(encoding="utf-8"))
                    valid, _reason = verify_artifact(doc, expected_path=path)
                except (OSError, ValueError, TypeError):
                    valid = False
                    doc = None
                if valid and has_complete_semantic_binding(doc) and \
                        (source_run_id is None or
                         doc.get("source_run_id") == source_run_id):
                    candidates.append(doc)
        if not candidates:
            return None
        # Same key can legitimately have repeated attempts.  Contradictory
        # actions/texts are retained as separate immutable artifacts, but a
        # normal Dream must still converge: otherwise every later run pays to
        # adjudicate the same conflict again and its verified count regresses.
        # Select the newest verified source deterministically and expose the
        # conflict to callers through diagnostics.  DeepDream/force-rejudge
        # remains the explicit path for obtaining a fresh judgment.
        result_keys = {
            _sha({"action": d.get("decision", {}).get("action"),
                  "synthesized_text": d.get("decision", {}).get(
                      "synthesized_text"),
                  "evidence_member_ids": sorted(
                      d.get("decision", {}).get("evidence_member_ids") or [])})
            for d in candidates
        }
        selected = max(candidates,
                       key=lambda d: (str(d.get("created_at", "")),
                                      str(d.get("artifact_id", ""))))
        if diagnostics is not None:
            diagnostics.update({
                "policy": "latest-verified",
                "candidate_artifacts": len(candidates),
                "distinct_outputs": len(result_keys),
                "conflict": len(result_keys) > 1,
                "selected_artifact_id": selected["artifact_id"],
            })
        return selected

    def add_to_index(self, doc: dict) -> None:
        """Atomically add one verified artifact to the rebuildable index."""
        valid, reason = verify_artifact(doc)
        if not valid:
            raise ValueError("refusing unverified artifact: " + reason)
        index = self._read_index()
        rows = index.setdefault("artifacts", {})
        ids = rows.setdefault(doc["reuse_key"], [])
        if doc["artifact_id"] not in ids:
            ids.append(doc["artifact_id"])
            ids.sort()
        index["schema_version"] = INDEX_SCHEMA
        index["updated_at"] = _now()
        self.derived_root.mkdir(parents=True, exist_ok=True)
        paths.atomic_write_text(self.index,
                                json.dumps(index, ensure_ascii=False, indent=2))

    def save_verified(self, doc: dict) -> tuple[Path, bool]:
        # The artifact write and index update form one serialized unit.  A
        # crash can leave a durable artifact with a stale index (which lookup
        # repairs), but two concurrent writers cannot publish conflicting
        # index versions or duplicate the same content-addressed file.
        with paths.byte_lock(self.root / ".adjudication.lock",
                             busy="adjudication artifact"):
            path, created = self.save(doc)
            self.add_to_index(doc)
            return path, created
