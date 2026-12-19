"""Dream stage package (P3a, review §8.2 done right).

The legacy ``engram.dream`` module surface is split into ``thresholds`` /
``candidate`` / ``render`` / ``publish`` / ``runs``; the cluster shares
``runtime`` (run contract), ``ai_client`` + ``ai_enhance`` (AI adjudication),
``audit`` + ``publish_recovery`` (DeepDream) and the adjudication trio.
This ``__init__`` re-exports the old ``engram.dream`` surface verbatim.
"""
from . import runtime
from .candidate import (
    _cluster,
    _dominant,
    _min_pair,
    _node_state_hash,
    _structural_gate,
    build_candidate,
)
from .publish import publish_package
from .render import render_memory_md
from .runs import _ManifestProgress, run
from .thresholds import (
    ALGORITHM_VERSION,
    BAND_LO,
    FLOOR,
    FULL_SCAN_MAX,
    TH_MERGE,
    K,
)

__all__ = [
    "ALGORITHM_VERSION",
    "BAND_LO",
    "FLOOR",
    "FULL_SCAN_MAX",
    "TH_MERGE",
    "K",
    "_ManifestProgress",
    "_cluster",
    "_dominant",
    "_min_pair",
    "_node_state_hash",
    "_structural_gate",
    "build_candidate",
    "publish_package",
    "render_memory_md",
    "run",
    "runtime",
]
