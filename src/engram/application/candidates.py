"""Candidate → intent → trusted writer (review §4.1/§7.1/§7.4, T13).

The AI/caller write path. Callers submit CANDIDATES — business intent
only::

    {"kind": "memory_upsert", "payload": {...},
     "idempotency_key": "..."}        # key optional, content-derived default

Never trusted from a candidate: id, ts, parents, actor, hash, batch_id
(review §4.1). The trusted writer generates every envelope field; the
candidate path only decides WHICH event identity a candidate maps to.

Idempotency (T13): each candidate maps to a stable idempotency key → a
DETERMINISTIC event id. A retry derives the same id, and
``ledger.append_events(..., idempotent=True)`` — under the append lock —
skips it when kind + canonical payload match and refuses when they
differ. Retries therefore add zero logical events; concurrent identical
submissions collapse to whichever wins the lock.

Write budget (§7.4): per-minute and per-session caps per actor, serialized
with durable local outbox operations (ADR 0020). Pending semantic groups
survive cache removal and process interruption. The raw ``append`` path
(human/direct) is unbudgeted; crash-exact quotas are not claimed.

Candidates are restricted to MATERIALIZED kinds: journal-only kinds
(session/publish/purge protocol events) are engine-owned, not caller
state changes (review §7.1: AI 不应自定身份或协议事件).
"""
from __future__ import annotations

import base64
import hashlib
import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

from .. import ledger as ledger_mod
from .. import paths as paths_mod
from ..domain.codec import canonical_json, payload_content_json
from ..domain.events import (
    KIND_ID_PREFIXES,
    MATERIALIZED_EVENT_KINDS,
    normalize_payload_timestamps,
    validate_payload,
)
from ..domain.ordering import committed_events
from ..provenance import writer_context
from . import outbox

# envelope fields the writer owns; their presence in a candidate is an
# attempted authority grab, not data (review §4.1)
PROTECTED_FIELDS = ("id", "ts", "parents", "hash", "actor", "batch_id")

CANDIDATE_KINDS = frozenset(MATERIALIZED_EVENT_KINDS)

_QUEUE_NAME = "queue.jsonl"


class CandidateRejected(ValueError):
    """Direct submission failed, with its durable quarantine outcome attached."""

    def __init__(self, report: dict):
        self.report = {**report, "rejected": True}
        super().__init__(next(iter(report["errors"].values()), "candidate submission rejected"))


# ---------------------------------------------------------------- keys


def derive_idempotency_key(kind: str, payload: dict,
                           explicit: str | None = None) -> str:
    """Stable key for a candidate. ``explicit`` caller keys (session- or
    task-scoped) are namespaced so they can never collide with
    content-derived keys; content keys hash the full normalized payload,
    so an identical re-extraction derives an identical key on every
    machine."""
    normalized = normalize_payload_timestamps(kind, payload)
    if explicit is not None:
        if not isinstance(explicit, str) or not explicit.strip():
            raise ValueError("idempotency_key must be a non-empty string")
        basis = canonical_json({"ns": "explicit", "key": explicit})
    else:
        basis = canonical_json({"ns": "content", "kind": kind,
                                "payload": normalized})
    return "iek-" + hashlib.sha256(basis.encode("utf-8")).hexdigest()


def candidate_event_id(kind: str, key: str) -> str:
    """Deterministic event id from the idempotency key — the retry anchor.
    Same prefix convention as every other writer, same 16-hex tail length,
    but derived, not random."""
    prefix = KIND_ID_PREFIXES.get(kind, kind[:3])
    digest = hashlib.sha256(f"cand:{key}".encode()).hexdigest()
    return f"{prefix}-{digest[:16]}"


# ---------------------------------------------------------- validation


def validate_candidate(candidate: dict) -> dict:
    """Candidate draft → validated intent, or ValueError/TypeError.

    Returns ``{"kind", "payload", "key", "event_id"}``. Pure — no ledger,
    no filesystem; the shared domain rulebook does the payload checks so
    a candidate that validates here is exactly what the writer accepts."""
    if not isinstance(candidate, dict):
        raise TypeError("candidate must be a JSON object")
    kind = candidate.get("kind")
    if kind not in CANDIDATE_KINDS:
        raise ValueError(
            f"candidate kind {kind!r} is not a caller-submittable"
            " materialized kind (journal/protocol events are engine-owned)")
    payload = candidate.get("payload")
    if not isinstance(payload, dict):
        raise TypeError("candidate payload must be a JSON object")
    grabbed = [f for f in PROTECTED_FIELDS if f in candidate]
    if grabbed:
        raise ValueError(
            f"candidate carries writer-owned field(s) {grabbed};"
            " submit {kind, payload, idempotency_key?} only (review §4.1)")
    payload_fields = [f for f in PROTECTED_FIELDS if f in payload]
    if payload_fields:
        # kind-specific legitimate payload fields (none today) would be
        # allowlisted here; ts/actor never are
        raise ValueError(
            f"candidate payload carries writer-owned field(s) {payload_fields}")
    validate_payload({"id": "<candidate>", "kind": kind, "payload": payload})
    key = derive_idempotency_key(kind, payload,
                                 candidate.get("idempotency_key"))
    return {"kind": kind,
            "payload": normalize_payload_timestamps(kind, payload),
            "key": key,
            "event_id": candidate_event_id(kind, key)}


# --------------------------------------------------------------- budget


@dataclass
class WriteBudget:
    """Per-actor write caps (§7.4). Mechanism only — policy comes from
    the caller (CLI flags / config); defaults are deliberately generous
    for a personal-scale single-writer setup."""
    per_minute: int = 30
    session: str | None = None
    per_session: int | None = None

    def __post_init__(self):
        for name, value in (("per_minute", self.per_minute), ("per_session", self.per_session)):
            if value is None and name == "per_session":
                continue
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a non-negative integer")
        if self.session is not None and not isinstance(self.session, str):
            raise TypeError("session must be a string or None")


def _queue_path(ledger_dir: Path, override) -> Path:
    """Legacy queue path, used only for read-only listing and migration."""
    return paths_mod.derived_root(ledger_dir, override) / "candidates" / _QUEUE_NAME


def _budget_allows(state: dict, actor: str, n: int, budget: WriteBudget,
                   now: datetime) -> bool:
    slot = state["actors"].setdefault(actor, {"sessions": {}})
    window = now.strftime("%Y-%m-%dT%H:%M")
    if slot.get("minute_window") != window:
        slot["minute_window"] = window
        slot["minute_count"] = 0
    if slot.get("minute_count", 0) + n > budget.per_minute:
        return False
    return not (budget.session is not None and budget.per_session is not None
                and slot["sessions"].get(budget.session, 0) + n
                > budget.per_session)


def _budget_consume(state: dict, actor: str, n: int, budget: WriteBudget,
                    now: datetime) -> None:
    slot = state["actors"][actor]
    slot["minute_count"] = slot.get("minute_count", 0) + n
    if budget.session is not None:
        slot["sessions"][budget.session] = \
            slot["sessions"].get(budget.session, 0) + n


def prepare_candidates(candidates: list[dict]) -> tuple[list[dict], dict[str, str]]:
    """Pure validation and stable in-group dedup, shared with impact preview."""
    intents: dict[str, dict] = {}
    explicit_keys: dict[str, str] = {}
    for candidate in candidates:
        intent = validate_candidate(candidate)
        prior = intents.get(intent["key"])
        if prior is not None:
            if prior["kind"] != intent["kind"] or canonical_json(prior["payload"]) != canonical_json(intent["payload"]):
                raise ValueError("idempotency key reused for different content inside one batch")
            continue
        intents[intent["key"]] = intent
        if candidate.get("idempotency_key") is not None:
            explicit_keys[intent["key"]] = candidate["idempotency_key"]
    return list(intents.values()), explicit_keys


def split_known(intents: list[dict], events: list[dict]) -> tuple[list[dict], list[str]]:
    """Partition against committed facts; orphan members are never duplicates."""
    known = {ev["id"]: (ev["kind"], payload_content_json(ev["payload"]))
             for ev in committed_events(events)[0]}
    fresh, duplicates = [], []
    for intent in intents:
        prev = known.get(intent["event_id"])
        if prev is None:
            fresh.append(intent)
        elif prev == (intent["kind"], payload_content_json(intent["payload"])):
            duplicates.append(intent["event_id"])
        else:
            raise ValueError(f"idempotency conflict: {intent['event_id']} already exists with different content")
    return fresh, duplicates


def _canonical_candidates(intents, explicit_keys):
    return [{"kind": item["kind"], "payload": item["payload"],
             **({"idempotency_key": explicit_keys[item["key"]]}
                if item["key"] in explicit_keys else {})} for item in intents]


def _result(*, appended=(), duplicate=(), pending=(), quarantined=(),
            submission_id=None, error=None) -> dict:
    return {"appended": list(appended), "duplicate": list(duplicate),
            "queued": list(pending), "committed": list(appended) + list(duplicate),
            "pending": list(pending), "quarantined": list(quarantined),
            "submission_id": submission_id,
            "errors": {submission_id: str(error)} if error else {},
            "budget_guarantee": "serialized-local-heuristic"}


def _legacy_paths(ledger_dir, derived_root):
    paths = [_queue_path(ledger_dir, None)]
    if derived_root is not None:
        paths.append(_queue_path(ledger_dir, derived_root))
    return list(dict.fromkeys(path.resolve() for path in paths))


def _migrate_legacy(store, ledger_dir, derived_root):
    """No boundaries existed: import each file as one conservative group."""
    for path in _legacy_paths(ledger_dir, derived_root):
        if not path.is_file():
            continue
        raw = path.read_bytes()
        source_digest = outbox.digest(str(path) + ":" + hashlib.sha256(raw).hexdigest())
        if not store.migrated(source_digest):
            document = {"legacy_source": str(path),
                        "legacy_raw": base64.b64encode(raw).decode("ascii")}
            event_ids, state, error = [], "pending", None
            content_digest = hashlib.sha256(raw).hexdigest()
            try:
                entries = [json.loads(line) for line in raw.decode("utf-8-sig").splitlines()
                           if line.strip()]
                drafts = [{"kind": entry.get("kind"), "payload": entry.get("payload"),
                           **({"idempotency_key": entry.get("key")}
                              if entry.get("key_explicit") else {})} for entry in entries]
                intents, explicit = prepare_candidates(drafts)
                if not intents:
                    raise ValueError("empty legacy queue")
                event_ids = [item["event_id"] for item in intents]
                authors, sessions = {}, {}
                for entry, draft in zip(entries, drafts):
                    eid = validate_candidate(draft)["event_id"]
                    authors[eid] = entry.get("actor", "ai")
                    sessions[eid] = entry.get("session")
                document.update(candidates=_canonical_candidates(intents, explicit),
                                authors=authors, sessions=sessions, provenance={},
                                external_parents=[], budget={"per_minute": 30,
                                                           "per_session": None})
                content_digest = outbox.digest(canonical_json(document["candidates"]))
            except (ValueError, TypeError, AttributeError) as exc:
                state, error = "quarantined", f"legacy group requires review: {exc}"
            store.add("legacy-" + source_digest[:24], document, event_ids,
                      content_digest=content_digest, state=state, error=error)
            store.record_migration(source_digest)
        # The source bytes are durable in the imported document before unlink.
        # Mixed-version writers must be stopped during upgrade (ADR 0020).
        path.unlink()


def _quarantine(store, row, reason):
    store.update(row["submission_id"], "quarantined", str(reason))
    return _result(submission_id=row["submission_id"],
                   quarantined=[row["submission_id"]], error=reason)


def _deliver(store, ledger_dir, row, budget, *, known_duplicates: list[str] | None = None):
    """Deliver a validated durable group, optionally reusing this call's advice.

    Only submit supplies ``known_duplicates``, from its immediately preceding
    advisory read under the same outbox lock. Durable bodies are still checked
    here, and the ledger writer still owns locked validation/idempotency. Flush
    has no prior read and must discover the current committed event set itself.
    """
    sid = row["submission_id"]
    try:
        document = json.loads(row["document"])
        intents, explicit = prepare_candidates(document["candidates"])
        if not intents or [i["event_id"] for i in intents] != json.loads(row["event_ids"]):
            raise ValueError("submission members do not match its durable identity")
        if outbox.digest(canonical_json(_canonical_candidates(intents, explicit))) != row["content_digest"]:
            raise ValueError("submission content digest mismatch")
        authors, sessions = document["authors"], document["sessions"]
        if not isinstance(document.get("provenance", {}), dict):
            raise TypeError("invalid original writer provenance")
        parents = document.get("external_parents", [])
        if not isinstance(parents, list) or not all(isinstance(p, str) for p in parents):
            raise TypeError("invalid original external parent allowlist")
        stored_budget = document.get("budget", {})
        if not isinstance(stored_budget, dict):
            raise TypeError("invalid original write budget")
        original_budget = WriteBudget(per_minute=stored_budget.get("per_minute", 30),
                                      per_session=stored_budget.get("per_session"))
        for intent in intents:
            eid = intent["event_id"]
            if not isinstance(authors[eid], str) or not authors[eid]:
                raise ValueError("invalid original author")
            if sessions[eid] is not None and not isinstance(sessions[eid], str):
                raise ValueError("invalid original session")
        from .purge import _references_target
        if any(_references_target(i["payload"], store.purged_targets()) for i in intents):
            store.update(sid, "cancelled", "target blocked by explicit purge", erase=True)
            return _result(quarantined=[sid], submission_id=sid,
                           error="target blocked by explicit purge")
    except (KeyError, ValueError, TypeError) as exc:
        return _quarantine(store, row, exc)
    if known_duplicates is None:
        try:
            events = list(ledger_mod.scan_events(ledger_dir))
        except (OSError, ValueError) as exc:
            store.update(sid, "pending", f"ledger read failed: {exc}")
            return _result(pending=[i["event_id"] for i in intents], submission_id=sid, error=exc)
        try:
            fresh, duplicates = split_known(intents, events)
        except ValueError as exc:
            return _quarantine(store, row, exc)
    else:
        duplicates = known_duplicates
        known_ids = set(duplicates)
        # Reuse only the classification, never the caller's mutable payloads.
        # Writes are always constructed from the checked durable group above.
        fresh = [intent for intent in intents if intent["event_id"] not in known_ids]
    if not fresh:
        store.update(sid, "committed", erase=True)
        return _result(duplicate=duplicates, submission_id=sid)
    if budget is None:
        budget = original_budget
    slices = {}
    for intent in fresh:
        eid = intent["event_id"]
        key = (authors[eid], sessions[eid])
        slices[key] = slices.get(key, 0) + 1
    state, now = store.budget(), datetime.now(UTC)
    trial = json.loads(canonical_json(state))
    for (author, session), count in slices.items():
        policy = replace(budget, session=session)
        if not _budget_allows(trial, author, count, policy, now):
            if known_duplicates is not None:
                # A raw writer may have landed a duplicate/conflict since the
                # advisory read. Refresh once before deferring for budget;
                # that path never reaches the authoritative append-lock check.
                return _deliver(store, ledger_dir, row, budget)
            actor_count = sum(n for (a, _s), n in slices.items() if a == author)
            reason = (f"atomic group has {len(fresh)} fresh event(s); actor {author!r} needs "
                      f"{actor_count}, per-minute cap={budget.per_minute}, "
                      f"per-session cap={budget.per_session}; write budget exhausted")
            if actor_count > budget.per_minute:
                reason += (f". Group exceeds the cap; keep it intact and explicitly run "
                           f"candidate flush --per-minute {actor_count} after review")
            if budget.per_session is not None and count > budget.per_session:
                reason += (f". Session group exceeds the cap; explicitly review "
                           f"--per-session {count} or keep it pending")
            store.update(sid, "pending", reason)
            return _result(duplicate=duplicates, pending=[i["event_id"] for i in fresh],
                           submission_id=sid, error=reason)
        _budget_consume(trial, author, count, policy, now)
    events = [{"id": intent["event_id"], "parents": None, "kind": intent["kind"],
               "ts": ledger_mod.utc_now_iso(), "actor": authors[intent["event_id"]],
               "payload": intent["payload"]} for intent in fresh]
    outcome = {}
    token = writer_context.set(document.get("provenance") or None)
    try:
        ledger_mod.append_events(ledger_dir, events,
                                 external_parents=frozenset(document.get("external_parents", [])),
                                 idempotent=True, atomic_batch=True, outcome=outcome)
    except ValueError as exc:
        if "preflight rejected" in str(exc) or "idempotency conflict" in str(exc):
            return _quarantine(store, row, exc)
        store.update(sid, "pending", f"ledger append requires recovery: {exc}")
        return _result(duplicate=duplicates, pending=[i["event_id"] for i in fresh],
                       submission_id=sid, error=exc)
    except (OSError, TimeoutError) as exc:
        store.update(sid, "pending", f"ledger append failed: {exc}")
        return _result(duplicate=duplicates, pending=[i["event_id"] for i in fresh],
                       submission_id=sid, error=exc)
    finally:
        writer_context.reset(token)
    appended = outcome["appended"]
    for eid in appended:
        _budget_allows(state, authors[eid], 0, replace(budget, session=sessions[eid]), now)
        _budget_consume(state, authors[eid], 1, replace(budget, session=sessions[eid]), now)
    store.save_budget(state)
    store.update(sid, "committed", erase=True)
    return _result(appended=appended, duplicate=duplicates + outcome["duplicate"], submission_id=sid)


def submit(ledger_dir: Path, candidates: list[dict], *,
           actor: str = "ai", budget: WriteBudget | None = None,
           derived_root: str | Path | None = None,
           external_parents: frozenset[str] = frozenset()) -> dict:
    """Durably accept one semantic group, then attempt an atomic ledger commit.

    Rejected groups remain quarantined and raise ``CandidateRejected`` (a
    ``ValueError`` for existing callers). Its ``report`` distinguishes retained
    rejected intent from committed memory. Flush isolates failures and continues.
    """
    intents, explicit = prepare_candidates(candidates)
    if not intents:
        return _result()
    if not isinstance(actor, str) or not actor:
        raise ValueError("actor must be a non-empty string")
    budget = budget or WriteBudget()
    ledger_dir = Path(ledger_dir)
    normalized = _canonical_candidates(intents, explicit)
    ids = [i["event_id"] for i in intents]
    sid = "sub-" + outbox.digest(canonical_json(ids))[:24]
    document = {"candidates": normalized, "authors": {eid: actor for eid in ids},
                "sessions": {eid: budget.session for eid in ids},
                "provenance": dict(writer_context.get() or {}),
                "external_parents": sorted(external_parents),
                "budget": {"per_minute": budget.per_minute, "per_session": budget.per_session}}
    with outbox.lock(ledger_dir), outbox.open_store(ledger_dir) as store:
        _migrate_legacy(store, ledger_dir, derived_root)
        # A conflicting committed key is a caller error before accepting it.
        _fresh, duplicates = split_known(intents, list(ledger_mod.scan_events(ledger_dir)))
        if len(duplicates) == len(intents):
            existing = store.get(sid)
            if existing is not None and existing["state"] == "pending":
                store.update(sid, "committed", erase=True)
            return _result(duplicate=duplicates, submission_id=sid)
        row = store.add(sid, document, ids, content_digest=outbox.digest(canonical_json(normalized)))
        if row["state"] in ("quarantined", "cancelled"):
            raise CandidateRejected(_result(
                quarantined=[sid], submission_id=sid, error=row["last_error"]))
        if row["state"] == "committed":
            # The accepted ledger was rewound or purged. Never resurrect an
            # already acknowledged group from an old retry automatically.
            raise CandidateRejected(_result(
                quarantined=[sid], submission_id=sid,
                error="previously committed submission is absent from ledger; inspect recovery"))
        report = _deliver(store, ledger_dir, row, budget, known_duplicates=duplicates)
        if report["quarantined"]:
            raise CandidateRejected(report)
        return report


def _row_entries(row):
    try:
        document = json.loads(row["document"])
        intents, explicit = prepare_candidates(document["candidates"])
        return [{"queued_at": row["created_at"], "actor": document["authors"][i["event_id"]],
                 "session": document["sessions"][i["event_id"]],
                 "key": explicit.get(i["key"], i["key"]), "key_explicit": i["key"] in explicit,
                 "event_id": i["event_id"], "kind": i["kind"], "payload": i["payload"],
                 "submission_id": row["submission_id"], "state": row["state"],
                 "last_error": row["last_error"]} for i in intents]
    except (ValueError, KeyError, TypeError):
        return [{"submission_id": row["submission_id"], "state": row["state"],
                 "queued_at": row["created_at"], "actor": "unknown", "kind": "invalid-group",
                 "event_id": "", "last_error": row["last_error"] or "malformed durable group"}]


def queue_entries(ledger_dir: Path, derived_root: str | Path | None = None) -> list[dict]:
    """Read-only inspection, including quarantined and unmigrated legacy state."""
    entries = [entry for row in outbox.read_rows(Path(ledger_dir)) for entry in _row_entries(row)]
    for path in _legacy_paths(Path(ledger_dir), derived_root):
        if not path.is_file():
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8-sig", errors="replace").splitlines(), 1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
                if not isinstance(item, dict):
                    raise TypeError("legacy row is not an object")
                entries.append({**item, "state": "legacy_pending", "legacy_path": str(path)})
            except (TypeError, ValueError) as exc:
                entries.append({"state": "quarantined", "kind": "invalid-legacy-row",
                                "actor": "unknown", "event_id": "", "legacy_path": str(path),
                                "last_error": f"line {number}: {exc}"})
    return entries


def queue_size(ledger_dir: Path, derived_root: str | Path | None = None) -> int:
    return sum(e["state"] in ("pending", "legacy_pending")
               for e in queue_entries(ledger_dir, derived_root))


def flush(ledger_dir: Path, *, actor: str = "ai", budget: WriteBudget | None = None,
          derived_root: str | Path | None = None, limit: int | None = None) -> dict:
    """Drain complete groups, preserving original authors and atomic boundaries."""
    if limit is not None and limit < 0:
        raise ValueError("flush limit must be non-negative")
    ledger_dir = Path(ledger_dir)
    result = _result()
    result["submission_ids"] = []
    consumed = 0
    with outbox.lock(ledger_dir), outbox.open_store(ledger_dir) as store:
        _migrate_legacy(store, ledger_dir, derived_root)
        for row in store.rows(("pending",)):
            try:
                members = json.loads(row["event_ids"])
                if not isinstance(members, list) or not all(isinstance(eid, str) for eid in members):
                    raise TypeError("malformed submission member list")
                count = len(members)
            except (ValueError, TypeError) as exc:
                _quarantine(store, row, exc)
                result["errors"][row["submission_id"]] = str(exc)
                continue
            if limit is not None and consumed + count > limit:
                result["limit_blocked"] = row["submission_id"]
                break
            report = _deliver(store, ledger_dir, row, budget)
            consumed += count
            for key in ("appended", "duplicate", "queued", "committed", "pending", "quarantined"):
                result[key].extend(report[key])
            result["errors"].update(report["errors"])
            result["submission_ids"].append(row["submission_id"])
        quarantined = store.rows(("quarantined",))
        result["quarantined"] = list(dict.fromkeys(result["quarantined"] +
                                                    [r["submission_id"] for r in quarantined]))
        result["dropped_invalid"] = len(quarantined)  # retained, not discarded
        # Member lists were checked above unless an explicit limit stopped us.
        # Read-only presentation handles malformed later groups without loss.
        result["remaining"] = sum(len(_row_entries(r)) for r in store.rows(("pending",)))
    return result
