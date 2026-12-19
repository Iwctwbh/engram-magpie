"""Run-id grammar — one compiled regex + validators for every reader.

Used to be five hand-copied variants (core/resume, core/dream_job,
api/dream, api/deepdream, api/dream_history) with subtly different
grouping; dream_history's archive-dir listing keeps its own legacy
date-name grammar on purpose."""
from __future__ import annotations

import re

# dream-20260908-142257-360c59 / deepdream-... — one grammar for all readers
RUN_ID = re.compile(r"^(?:dream|deepdream)-\d{8}-\d{6}-[0-9a-f]{6}$")


def valid_run_id(run_id, *, task: str | None = None) -> bool:
    """Grammar + optional task-prefix check (``dream-…``/``deepdream-…``)."""
    return isinstance(run_id, str) and bool(RUN_ID.fullmatch(run_id)) and \
        (task is None or run_id.startswith(f"{task}-"))
