"""Small, dependency-free digests shared by embed, Dream and Web.

Keep these helpers outside :mod:`engram.embed`: importing the core CLI or
the read-only Web surface must not pull NumPy or a model runtime into the
process merely to validate a package.
"""
from __future__ import annotations

import re

from .domain.codec import content_sha256, sha256_joined

PREPROCESS_VERSION = "v1"
MEMORY_STATE_VERSION = "v2"


def _digest(parts: list[str]) -> str:
    return "sha256:" + sha256_joined(parts)


def normalize_text(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip())


def content_hash(text: str) -> str:
    """Digest only the semantic embedding input.

    Receipt activity deliberately does not invalidate vectors.
    """
    return _digest([PREPROCESS_VERSION, normalize_text(text)])


def memory_state_hash(*, memory_id: str, text: str, level: str,
                      status: str, scope: str | None,
                      memory_type: str,
                      semantic_key: str | None = None,
                      source: str | None = None) -> str:
    """Digest fields that can change a rendered Dream baseline row."""
    body = {
        "id": memory_id,
        "level": level,
        "scope": scope or "general",
        "semantic_key": semantic_key,
        "source": source,
        "status": status,
        "text": normalize_text(text),
        "type": memory_type,
        "version": MEMORY_STATE_VERSION,
    }
    return content_sha256(body)


def memory_state_hash_of(row: dict) -> str:
    """Dict-row convenience wrapper over :func:`memory_state_hash` — the
    single adapter so candidate and recovery never drift apart."""
    return memory_state_hash(
        memory_id=row["id"], text=row["text"], level=row["level"],
        status=row["status"], scope=row["scope"],
        memory_type=row["type"], semantic_key=row.get("semantic_key"),
        source=row.get("source"))
