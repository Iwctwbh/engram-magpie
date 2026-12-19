"""Query layer (review §8.2): typed reads over the materialized state.

``scoring`` (pure score formula + context loading), ``lineage`` (branch
DAG and current-version resolution), ``retrieval`` (hard filters, seed
providers, RRF fusion, bundle assembly). Query may depend on ``domain``
and sqlite3; never on the ledger files, the projector internals, the
Web layer, or AI backends.
"""
from . import lineage, retrieval, scoring

__all__ = ["lineage", "retrieval", "scoring"]
