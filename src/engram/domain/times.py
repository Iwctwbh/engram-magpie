"""Timestamp semantics for the ledger (review §5.2, P0-0.2).

Every timestamp that enters the ledger must be an ISO-8601 instant with an
explicit timezone. Writers canonicalize to one UTC rendering —
``YYYY-MM-DDTHH:MM:SS.mmmZ``, exactly what ``ledger.utc_now_iso()``
produces — because replay compares timestamps as PLAIN STRINGS:

- the topological frontier tie-break sorts by ``(ts, id)``;
- ``last_recalled_at`` is a Python ``max()`` / SQLite scalar ``MAX()``
  over the stored strings.

Lexicographic order equals chronological order ONLY inside one canonical
rendering. A mixed-format ledger (``+02:00`` offsets next to ``Z``)
breaks both determinism and the §14.6 counter-preservation fix, so the
format is enforced at the door: readers VALIDATE (parse + tz present),
writers NORMALIZE (rewrite to canonical UTC before hashing).

Pure stdlib; imported by both ledger.py (envelope) and events.py
(payload fields) — it must never import either.
"""
from __future__ import annotations

from datetime import UTC, datetime

# canonical rendering: millisecond precision, UTC, trailing Z
_CANONICAL = "%Y-%m-%dT%H:%M:%S.%f"


def parse_ts(value, *, field: str = "ts") -> datetime:
    """Parse an ISO-8601 timestamp that carries a timezone.

    Raises ValueError for non-strings, unparseable values, and naive
    (timezone-less) timestamps. ``Z`` and numeric offsets are accepted;
    the returned datetime keeps its original tzinfo.
    """
    if not isinstance(value, str) or not value.strip():
        raise ValueError(
            f"{field} must be an ISO-8601 timestamp string, got {value!r}")
    text = value.strip()
    try:
        dt = datetime.fromisoformat(text)          # handles 'Z' on 3.11+
    except ValueError as exc:
        raise ValueError(
            f"{field}: invalid ISO-8601 timestamp {value!r}") from exc
    if dt.tzinfo is None or dt.tzinfo.utcoffset(dt) is None:
        raise ValueError(
            f"{field}: timestamp must carry a timezone (UTC): {value!r}")
    return dt


def validate_ts(value, *, field: str = "ts") -> None:
    """Reader-side check: parseable + timezone-aware (any offset)."""
    parse_ts(value, field=field)


def normalize_ts(value, *, field: str = "ts") -> str:
    """Writer-side canonicalization: UTC, millisecond precision, ``Z``."""
    dt = parse_ts(value, field=field).astimezone(UTC)
    return dt.strftime(_CANONICAL)[:-3] + "Z"


def is_canonical(value) -> bool:
    """True when the string is already in canonical UTC rendering."""
    if not isinstance(value, str):
        return False
    try:
        return normalize_ts(value) == value
    except ValueError:
        return False


def as_of_text(value) -> str | None:
    """Normalize an as_of-ish value (str/datetime/None) to ISO text.

    Aware inputs render as UTC seconds; naive or unparseable inputs pass
    through as text — the run record keeps what it was GIVEN instead of
    guessing a timezone (an honest ``str`` the strict reader will reject
    later, never a silently invented zone).
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat(timespec="seconds") \
            if value.tzinfo else value.isoformat(timespec="seconds")
    text = str(value).replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return str(value)
    return parsed.astimezone(UTC).isoformat(timespec="seconds") \
        if parsed.tzinfo else str(value)
