"""Application layer (review §8.2): use cases over the engine layers.

``candidates`` is the AI/caller write path of review §4.1/§7.1 — candidate
drafts in, validated intents out, trusted writer only. ``purge`` is the
sanctioned physical-repair use case (§3.2): tombstone receipts, never
silent edits. Application may depend on domain, ledger, paths,
projection, and query; never on the Web layer or AI backends.
"""
from . import candidates, purge

__all__ = ["candidates", "purge"]
