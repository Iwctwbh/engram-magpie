"""Compatibility alias (P3a facade): canonical home is engram.dream.artifacts.

Module-object alias: engram.adjudication_artifacts IS engram.dream.artifacts.
"""
import sys

from engram.dream import artifacts as _m

sys.modules[__name__] = _m
