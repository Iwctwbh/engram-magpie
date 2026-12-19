"""Projection layer (review §8.2): event SET -> SQLite tables.

The projector is a pure reducer given a connection; ``invariants`` holds
the cross-row checks; ``digest`` computes logical state identity;
``checkpoint`` is the optional incremental cursor (a disposable cache).
Projection may depend on ``domain`` and the ledger reader, never on the
query/web/AI layers.
"""
from . import checkpoint, digest, invariants, projector

__all__ = ["checkpoint", "digest", "invariants", "projector"]
