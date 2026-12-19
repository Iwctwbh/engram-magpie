"""Canonical event identity: content-addressed hashing (review §8.2).

The envelope hash IS the event's identity — the ledger stores it beside
every line, ordering deduplicates by it, and fingerprints compose it.
Identity is therefore a domain concept: it must be computable without any
ledger file or database.
"""
from __future__ import annotations

import hashlib
import json

_ENVELOPE_KEYS = ("id", "parents", "kind", "ts", "actor", "payload", "provenance")


def canonical_json(obj) -> str:
    # allow_nan=False: NaN/Infinity are not valid JSON — a browser
    # JSON.parse would reject the whole line, and the bytes would already
    # be immutable truth (review §5.3 / P0-0.3)
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False)


def content_sha256(value) -> str:
    """``sha256:``-prefixed content digest of the canonical-JSON body —
    the single digest recipe for packages, requests, and receipts."""
    return "sha256:" + hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def sha256_joined(parts, sep: str = "\x1f") -> str:
    """Bare hex digest of ``sep``-joined parts (fingerprint recipe)."""
    return hashlib.sha256(sep.join(str(p) for p in parts).encode("utf-8")).hexdigest()


def event_hash(event: dict) -> str:
    body = {k: event[k] for k in _ENVELOPE_KEYS if k in event}
    return content_sha256(body)


def payload_content_json(payload: dict) -> str:
    """Canonical payload WITHOUT the ``batch_id`` writer tag — the
    business-content basis for idempotency comparisons. ``batch_id`` is
    writer machinery assigned at append time (a retry gets a fresh one),
    so it must never make two identical business payloads look
    different (T13 × §4.3 interaction)."""
    if "batch_id" not in payload:
        return canonical_json(payload)
    return canonical_json({k: v for k, v in payload.items()
                           if k != "batch_id"})
