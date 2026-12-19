"""Derived summary cache (plan P3): content-digest-keyed bounded
summaries in ``<derived-root>/summaries-v1.json`` — a sidecar under the
machine-local ``.cache/engram`` tree, never a table in the replayed
SQLite projection, so replay/snapshot/determinism contracts are
untouched and the whole file is rebuildable from the ledger.

Keying: ``sha256(algorithm-id || text)`` — content only. Superseding or
editing a memory produces new text and therefore a new key (the old
entry ages out as unreachable garbage); receipts and scores never
invalidate a summary because they never change the key. Concurrent
writers race last-writer-wins on the whole file; a lost entry is simply
recomputed on the next miss, so no lock is required.

Failure contract: a missing or corrupt cache file degrades to the pure
deterministic extract (``context.summarize``) — packaging never fails
because of the cache.

The v2 algorithm key invalidates legacy character-truncated summaries. The
sidecar's JSON format/name is unchanged; legacy entries are simply cache
misses, and read-only callers never migrate or rewrite them.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

from ..query.context import SUMMARY_CAP, count_tokens, summarize

ALGORITHM_ID = "extract-complete-sentences/v2"
CACHE_NAME = "summaries-v1.json"
MAX_ENTRIES = 20000          # bounded sidecar: oldest inserts drop first


def content_key(text: str) -> str:
    return hashlib.sha256(
        f"{ALGORITHM_ID}\0{text}".encode()).hexdigest()


class SummaryCache:
    """Read-through cache over the derived sidecar. ``summary_for`` is
    the ``summary_provider`` hook ``ContextPackager.package`` accepts."""

    def __init__(self, root, *, read_only: bool = False):
        self.path = Path(root) / CACHE_NAME
        self.read_only = read_only
        self._data: dict[str, str] = {}
        try:
            loaded = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                self._data = {k: v for k, v in loaded.items()
                              if isinstance(k, str) and isinstance(v, str)}
        except (OSError, ValueError):
            self._data = {}        # missing/corrupt: rebuildable derived

    def summary_for(self, text: str, *, cap_tokens: int = SUMMARY_CAP) -> str:
        raw = str(text or "")
        key = content_key(raw)
        hit = self._data.get(key)
        if hit is not None:
            return hit
        value = summarize(raw, cap_tokens, count_tokens)
        if not self.read_only and value:
            self._data[key] = value
            if len(self._data) > MAX_ENTRIES:
                # evict oldest-inserted entries (dict preserves order);
                # never the freshly computed key
                for k in list(self._data)[:len(self._data) - MAX_ENTRIES]:
                    if k != key:
                        self._data.pop(k, None)
            self._flush()
        return value

    def _flush(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_name(self.path.name + ".tmp")
            tmp.write_text(
                json.dumps(self._data, ensure_ascii=False, sort_keys=True),
                encoding="utf-8")
            os.replace(tmp, self.path)
        except OSError:
            pass                   # derived state only; next miss recomputes
