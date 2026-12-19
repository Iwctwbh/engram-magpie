"""Compatibility alias (P3a facade): canonical home is ``engram.dream.adjudication``."""
import sys

from engram.dream import adjudication as _m

sys.modules[__name__] = _m
