"""Compatibility alias (P3a facade): canonical home is engram.dream.recovery.

Module-object alias: engram.adjudication_recovery IS engram.dream.recovery.
"""
import sys

from engram.dream import recovery as _m

sys.modules[__name__] = _m
