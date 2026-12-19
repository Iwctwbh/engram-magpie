"""Compatibility shim — the CLI lives in ``engram.cli`` (P5).

pyproject's entry point ``engram.__main__:main`` is unchanged.
"""
from .cli import main

__all__ = ["main"]

if __name__ == "__main__":
    main()
