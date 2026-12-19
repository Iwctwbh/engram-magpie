"""Shared event vocabulary + payload validation — the single rulebook.

Both the append path (preflight, PLAN P0-A) and replay call the SAME
``validate_payload`` so the two rule sets can never drift: whatever
appends successfully is guaranteed replayable, and whatever replay
rejects can never reach disk through the CLI.

Only PURE checks live here (field presence, enums, ranges, shapes).
Checks that need materialized state — target existence, from==current
transitions, semantic-key collisions — stay in replay, which owns state.
"""
from __future__ import annotations

import math
import re
import uuid

from .times import normalize_ts, parse_ts, validate_ts

MEMORY_TYPES = {"fact", "preference", "rule", "decision", "state", "task",
                "experience", "reflection", "code_change", "procedure"}
LEVELS = {"locked", "core", "normal"}
STATUSES = {"active", "disputed", "superseded", "expired", "retracted",
            "forgotten"}
MATERIALIZED_EVENT_KINDS = {
    "memory_upsert", "edge_upsert", "evidence_upsert", "asset_register",
    "asset_attach", "level_change", "supersede", "recall_receipt",
    "usage_receipt", "adoption_receipt", "status_change",
}
# These event types are intentionally retained for audit without changing
# the current materialized node graph yet. Covers the v3 envelope's
# session, publish, and meta domains (design §二): they are the ledger's
# memory of its own operation, not memory-node state.
# ``batch_commit`` (§4.3 方案 B) is the crash-atomicity marker: it is the
# LAST line of an atomic batch and vouches for the batch's members.
JOURNAL_ONLY_EVENT_KINDS = {
    "session_note", "publish_receipt", "override_receipt",
    "session_start", "checkpoint",
    "snapshot_marker", "purge_receipt", "rollback_receipt",
    "stream_register", "project_link", "migration_receipt",
    "batch_commit",
}
KNOWN_EVENT_KINDS = MATERIALIZED_EVENT_KINDS | JOURNAL_ONLY_EVENT_KINDS
# id-space convention shared by every writer: readable auto-id prefixes
# per kind (avoids the v2 migrated id namespaces e-*/cp-*/sess-*/mp-*).
# The deterministic candidate path derives ids from these prefixes too
# (engram.application.candidates, review §4.1).
KIND_ID_PREFIXES = {
    "memory_upsert": "mem", "evidence_upsert": "evd", "supersede": "sup",
    "edge_upsert": "edg", "asset_register": "ast", "asset_attach": "atk",
    "level_change": "lvl",
    "status_change": "stc", "recall_receipt": "rcp", "usage_receipt": "use",
    "adoption_receipt": "adp", "session_start": "ses", "checkpoint": "chk",
    "session_note": "not", "publish_receipt": "pub", "override_receipt": "ovr",
    "snapshot_marker": "snm", "purge_receipt": "prg", "rollback_receipt": "rbk",
    "stream_register": "str", "project_link": "prj",
    "migration_receipt": "mgr", "batch_commit": "bat",
}


def make_event_id(kind: str) -> str:
    """Fresh readable event id: ``KIND_ID_PREFIXES[kind]`` + 16 hex of uuid4 —
    the single generator so no writer hand-rolls prefix/uuid shapes."""
    return f"{KIND_ID_PREFIXES[kind]}-{uuid.uuid4().hex[:16]}"
DAG_RELATIONS = {"supersedes", "derived_from", "before", "after", "part_of"}
RELATIONS = DAG_RELATIONS | {
    "supports", "contradicts", "about", "related_to", "caused_by", "evokes",
    "attached_to",
}
_SEMANTIC_KEY_TYPES = {"rule", "preference", "procedure"}

# ------------------------------------------------- asset protocol (r3 §6)
# v2 asset payloads carry schema_version="asset/2"; v1 events (no
# schema_version) stay replayable with the legacy free-form rules.
ASSET_SCHEMA_VERSION = "asset/2"
SENSITIVITY_LEVELS = {"public", "internal", "private", "restricted"}
RETENTION_POLICIES = {"keep", "review"}
ASSET_ROLES = {"evidence", "illustration", "source", "output"}
_SHA256_RE = re.compile(r"sha256:[0-9a-f]{64}")
_ASSET_REF_RE = re.compile(r"asset:sha256:[0-9a-f]{64}")
# type/subtype per RFC 9110 tokens, lowercase, no parameters
_MEDIA_TYPE_RE = re.compile(r"[a-z0-9!#$&^_.+-]{1,127}/[a-z0-9!#$&^_.+-]{1,127}")
_DRIVE_LETTER_RE = re.compile(r"^[A-Za-z]:")
# content-derived fields: same digest implies same value, so disagreement
# is an import defect or a forged event — replay must reject (r3 field
# split; subjective fields merge deterministically in the reducer)
ASSET_CONTENT_DERIVED_FIELDS = ("byte_size", "media_type")


def _reject_dangerous_ref(eid: str, ref) -> None:
    """Hard rejects for EVERY asset version (PLAN P0): data URIs are raw
    content, not references; file:///absolute/.. paths are device-bound
    and leak filesystem layout (D3/D10)."""
    if not isinstance(ref, str):
        return
    low = ref.lower()
    if (low.startswith(("data:", "file://"))
            or ref.startswith(("/", "\\")) or ".." in ref
            or "\x00" in ref):
        raise ValueError(
            f"{eid}: asset ref scheme not allowed (data:/file:///"
            "absolute/traversal are rejected): {ref[:48]!r}")


def _validate_asset_register(eid: str, p: dict) -> None:
    _str_field(eid, p, "digest")
    _reject_dangerous_ref(eid, p.get("ref"))
    for field in ("caption", "meaning"):
        value = p.get(field)
        if isinstance(value, str) and value.lower().startswith("data:"):
            raise ValueError(f"{eid}: {field} must not carry a data: URI"
                             " (raw content belongs in the object store)")
    version = p.get("schema_version")
    if version is None:
        return                      # v1 legacy event: stays replayable
    if version != ASSET_SCHEMA_VERSION:
        raise ValueError(
            f"{eid}: unknown asset schema_version {version!r}"
            f" (expected {ASSET_SCHEMA_VERSION!r})")
    if not _SHA256_RE.fullmatch(p["digest"]):
        raise ValueError(f"{eid}: v2 digest must be sha256:<64 lowercase hex>")
    ref = p.get("ref")
    if not isinstance(ref, str) or not _ASSET_REF_RE.fullmatch(ref) \
            or ref != "asset:" + p["digest"]:
        raise ValueError(
            f"{eid}: v2 ref must be asset:sha256:<same hex as digest>")
    byte_size = p.get("byte_size")
    if byte_size is not None and (isinstance(byte_size, bool)
                                  or not isinstance(byte_size, int)
                                  or byte_size <= 0):
        raise ValueError(f"{eid}: byte_size must be a positive integer")
    media_type = p.get("media_type")
    if media_type is not None and (not isinstance(media_type, str)
                                   or not _MEDIA_TYPE_RE.fullmatch(media_type)):
        raise ValueError(
            f"{eid}: media_type must be lowercase type/subtype without"
            f" parameters, got {media_type!r}")
    if p.get("sensitivity") is not None \
            and p["sensitivity"] not in SENSITIVITY_LEVELS:
        raise ValueError(f"{eid}: bad sensitivity {p['sensitivity']!r}")
    if p.get("retention") is not None \
            and p["retention"] not in RETENTION_POLICIES:
        raise ValueError(f"{eid}: bad retention {p['retention']!r}")
    encryption = p.get("encryption")
    if encryption is not None:
        if not isinstance(encryption, dict):
            raise TypeError(f"{eid}: encryption must be an object")
        _str_field(eid, encryption, "scheme")
        if "key_ref" in encryption:
            # r3: key ids are provider-local metadata (per-machine keys are
            # legitimate for one digest) and never enter the global ledger
            raise ValueError(f"{eid}: encryption.key_ref is provider-local"
                             " metadata and must not be ledger-recorded")
    source_name = p.get("source_name")
    if source_name is not None and (
            not isinstance(source_name, str) or not source_name.strip()
            or len(source_name) > 255 or "/" in source_name
            or "\\" in source_name or source_name in {".", ".."}
            or _DRIVE_LETTER_RE.match(source_name)
            or any(ord(c) < 0x20 for c in source_name)
            or source_name.lower().startswith("data:")):
        raise ValueError(
            f"{eid}: source_name must be a sanitized basename"
            " (no paths, no control characters, <= 255 chars)")


def _validate_asset_attach(eid: str, p: dict) -> None:
    _str_field(eid, p, "memory_id")
    _str_field(eid, p, "digest")
    if not _SHA256_RE.fullmatch(p["digest"]):
        raise ValueError(f"{eid}: digest must be sha256:<64 lowercase hex>")
    if p.get("role", "evidence") not in ASSET_ROLES:
        raise ValueError(f"{eid}: bad asset role {p.get('role')!r}")
    ordinal = p.get("ordinal", 0)
    if isinstance(ordinal, bool) or not isinstance(ordinal, int) or ordinal < 0:
        raise ValueError(f"{eid}: ordinal must be a non-negative integer")
    caption = p.get("caption")
    if caption is not None and (not isinstance(caption, str)
                                or len(caption) > 2000
                                or caption.lower().startswith("data:")):
        raise ValueError(f"{eid}: caption must be a bounded plain string")

# Payload fields that carry timestamps (review §5.2 / P0-0.2). Readers
# VALIDATE them (parse + timezone); the append path NORMALIZES them to
# the canonical UTC rendering before the envelope hash is computed.
PAYLOAD_TIMESTAMP_FIELDS: dict[str, tuple[str, ...]] = {
    "memory_upsert": ("recorded_at", "valid_from", "valid_until"),
    "edge_upsert": ("valid_from", "valid_until"),
    "evidence_upsert": ("created_at",),
    "asset_register": ("created_at",),
}


def normalize_payload_timestamps(kind: str, payload: dict) -> dict:
    """Return a copy of ``payload`` with every known timestamp field
    canonicalized to ``YYYY-MM-DDTHH:MM:SS.mmmZ`` (writer-side only)."""
    fields = PAYLOAD_TIMESTAMP_FIELDS.get(kind, ())
    if not fields:
        return payload
    out = dict(payload)
    for field in fields:
        if out.get(field) is not None:
            out[field] = normalize_ts(out[field], field=field)
    return out


def _validate_payload_timestamps(eid: str, kind: str, p: dict) -> None:
    for field in PAYLOAD_TIMESTAMP_FIELDS.get(kind, ()):
        if p.get(field) is not None:
            validate_ts(p[field], field=f"{kind}.{field}")
    if p.get("valid_from") is not None and p.get("valid_until") is not None \
            and kind in ("memory_upsert", "edge_upsert") \
            and parse_ts(p["valid_from"]) > parse_ts(p["valid_until"]):
        raise ValueError(
            f"{eid}: valid_from must not be after valid_until")


def _str_field(eid: str, p: dict, key: str) -> None:
    value = p.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{eid}: {key} must be a non-empty string")


def _range_ok(eid: str, p: dict, key: str, low: float, high: float) -> None:
    value = p.get(key)
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)) \
            or not low <= value <= high:
        raise ValueError(f"{eid}: {key} must be between {low} and {high}")


def _positive_delta(eid: str, p: dict) -> int:
    delta = p.get("delta", 1)
    if isinstance(delta, bool) or not isinstance(delta, int) or delta <= 0:
        raise ValueError(f"{eid}: delta must be a positive integer")
    return delta


def validate_payload(event: dict) -> None:
    """Pure payload validation per kind. Raises ValueError/TypeError with
    the event id prefix; never touches a database."""
    eid = event.get("id", "<unknown>")
    kind = event.get("kind")
    p = event.get("payload")
    if not isinstance(p, dict):
        raise TypeError(f"{eid}: payload must be an object")
    if kind not in KNOWN_EVENT_KINDS:
        raise ValueError(f"{eid}: unknown event kind {kind!r}")
    _validate_payload_timestamps(eid, kind, p)

    if kind == "memory_upsert":
        _str_field(eid, p, "memory_id")
        _str_field(eid, p, "text")
        if p["type"] not in MEMORY_TYPES:
            raise ValueError(f"{eid}: bad type {p.get('type')!r}")
        if p.get("level", "normal") not in LEVELS:
            raise ValueError(f"{eid}: bad level {p.get('level')!r}")
        if p.get("status", "active") not in STATUSES:
            raise ValueError(f"{eid}: bad status {p.get('status')!r}")
        if p["type"] in _SEMANTIC_KEY_TYPES:
            key = p.get("semantic_key")
            if not isinstance(key, str) or not key.strip():
                raise ValueError(f"{eid}: {p['type']} requires semantic_key")
        _range_ok(eid, p, "confidence", 0.0, 1.0)
        _range_ok(eid, p, "importance", 0.0, 1.0)
        _range_ok(eid, p, "affect", -1.0, 1.0)
    elif kind == "edge_upsert":
        _str_field(eid, p, "src")
        _str_field(eid, p, "dst")
        _str_field(eid, p, "relation")
        if p["relation"] not in RELATIONS:
            raise ValueError(f"{eid}: unknown relation {p['relation']!r}")
        if p["src"] == p["dst"] and \
                p["relation"] in DAG_RELATIONS | {"supports"}:
            raise ValueError(f"{eid}: {p['relation']} self-loop is not allowed")
        _range_ok(eid, p, "weight", 0.0, 1.0)
        _range_ok(eid, p, "confidence", 0.0, 1.0)
    elif kind == "evidence_upsert":
        _str_field(eid, p, "evidence_id")
    elif kind == "asset_register":
        _validate_asset_register(eid, p)
    elif kind == "asset_attach":
        _validate_asset_attach(eid, p)
    elif kind == "level_change":
        _str_field(eid, p, "memory_id")
        if p.get("to") not in LEVELS or p.get("from") not in LEVELS:
            raise ValueError(f"{eid}: invalid level transition")
    elif kind == "supersede":
        _str_field(eid, p, "target")
    elif kind == "status_change":
        _str_field(eid, p, "memory_id")
        if p.get("from") not in STATUSES or p.get("to") not in STATUSES:
            raise ValueError(f"{eid}: invalid status transition")
    elif kind in ("recall_receipt", "usage_receipt"):
        _str_field(eid, p, "memory_id")
        _positive_delta(eid, p)
    elif kind == "adoption_receipt":
        _str_field(eid, p, "memory_id")
    elif kind == "batch_commit":
        # §4.3 方案 B crash-atomicity marker: vouches for exactly
        # ``count`` member events whose payload carries the same
        # ``batch_id``; ``digest`` is recomputed over the members'
        # (id, envelope hash) pairs (see ordering.batch_digest)
        _str_field(eid, p, "batch_id")
        count = p.get("count")
        if isinstance(count, bool) or not isinstance(count, int) \
                or count <= 0:
            raise ValueError(f"{eid}: batch_commit count must be a"
                             " positive integer")
        digest = p.get("digest")
        if not isinstance(digest, str) or not digest.startswith("sha256:") \
                or len(digest) != 7 + 64:
            raise ValueError(f"{eid}: batch_commit digest must be a"
                             " sha256:<64 hex> string")
    # business events MAY carry payload.batch_id (atomic-batch members);
    # when present it must be a non-empty string so a torn/garbled claim
    # cannot silently smuggle through validation
    if kind in MATERIALIZED_EVENT_KINDS and "batch_id" in p \
            and (not isinstance(p["batch_id"], str)
                 or not p["batch_id"].strip()):
        raise ValueError(f"{eid}: batch_id must be a non-empty string")
    # other journal-only kinds: envelope validation only (free-form payloads)


# ----------------------------------------------------- envelope validation

def _require_finite_json(value, where: str) -> None:
    """Recursively reject non-finite floats: they serialize as bare
    ``NaN``/``Infinity`` tokens that strict JSON parsers reject (P0-0.3)."""
    if isinstance(value, bool):      # bool is an int subclass — fine
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(
                f"{where}: non-finite float (NaN/Infinity)"
                " is not representable in strict JSON")
    elif isinstance(value, dict):
        for key, item in value.items():
            _require_finite_json(item, f"{where}.{key}")
    elif isinstance(value, (list, tuple)):
        for i, item in enumerate(value):
            _require_finite_json(item, f"{where}[{i}]")


def validate_event(event: dict) -> None:
    """Envelope contract for ANY event about to enter the ledger.

    Moved here from ledger.py (PLAN P9/D1): it is a pure rule of the
    event model, and keeping it in domain lets projection.checkpoint
    validate without importing the writer — breaking the last static
    projection→ledger edge."""
    for key in ("id", "parents", "kind", "ts", "payload"):
        if key not in event:
            raise ValueError(f"event missing key: {key}")
    if not isinstance(event["parents"], list):
        raise TypeError("parents must be a list")
    if not isinstance(event["payload"], dict):
        raise TypeError("payload must be an object")
    if not isinstance(event["id"], str) or not event["id"].strip():
        raise ValueError("id must be a non-empty string")
    if not isinstance(event["kind"], str) or not event["kind"].strip():
        raise ValueError("kind must be a non-empty string")
    # semantic timestamp check: parseable ISO-8601 WITH timezone. Replay
    # compares ts as plain strings, so mixed formats would break both
    # the (ts, id) frontier tie-break and last_recalled_at max() — the
    # writer canonicalizes; readers only validate (P0-0.2).
    validate_ts(event["ts"], field="ts")
    if any(not isinstance(parent, str) or not parent.strip()
           for parent in event["parents"]):
        raise ValueError("parents must contain non-empty strings")
    _require_finite_json(event["payload"], "payload")