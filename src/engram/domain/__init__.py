"""Domain layer (review §8.2): the pure event model.

Modules here depend on the standard library only — never on SQLite, the
filesystem, the Web layer, or AI backends. ``domain`` defines what an
event IS (vocabulary, payload rules, canonical identity, ordering) plus
its advisory temporal comparisons (``temporal``); everything that
persists, projects, or queries lives outside.
"""
from . import codec, events, ordering, temporal, times

__all__ = ["codec", "events", "ordering", "temporal", "times"]
