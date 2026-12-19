"""Compatibility alias (P3a facade): canonical home is engram.dream.runtime.

Module-object alias: engram.dream_runtime IS engram.dream.runtime — attribute
patches (e.g. archive_run) land on the same module either way.
"""
import sys

from engram.dream import runtime as _m

sys.modules[__name__] = _m
