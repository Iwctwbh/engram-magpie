"""Advisory validity comparisons; never adjudicate explicit conflicts."""

import math

from .times import parse_ts


def interval(value):
    lo = parse_ts(value["valid_from"]) if value.get("valid_from") else None
    hi = parse_ts(value["valid_until"]) if value.get("valid_until") else None
    if lo is not None and hi is not None and lo > hi:
        raise ValueError("reversed validity interval")
    return lo, hi


def validity(value, as_of):
    """Closed endpoints match existing edge traversal; missing = unknown."""
    lo, hi = interval(value)
    if lo is not None and as_of < lo:
        return "future"
    if hi is not None and as_of > hi:
        return "past"
    return "valid" if lo is not None and hi is not None else "unknown"


def coexistence(left, right, *, explicit_conflict=False):
    if explicit_conflict:
        return "explicit-conflict"
    a, b = interval(left)
    c, d = interval(right)
    if (b is not None and c is not None and b < c) or (d is not None and a is not None and d < a):
        return "disjoint"
    return "overlap" if all(x is not None for x in (a, b, c, d)) else "unknown"


def cluster_window(members, max_days=90):
    """Whole-cluster advisory, never infer validity from recorded_at."""
    if not isinstance(max_days, (int, float)) or not math.isfinite(max_days) or max_days <= 0:
        raise ValueError("max_days must be positive")
    bounds = [interval(member) for member in members]
    if not bounds or any(lo is None or hi is None for lo, hi in bounds):
        return {"status": "unknown", "span_days": None}
    days = (max(hi for _, hi in bounds) - min(lo for lo, _ in bounds)).total_seconds() / 86400
    return {"status": "review" if days > max_days else "within", "span_days": days}
