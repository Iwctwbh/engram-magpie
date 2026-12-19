"""SearchBus: the bounded, per-app search trail with privacy modes.

A UI-convenience derived artifact (persisted under <derived>/history/) —
moved out of the API layer (P6) so app wiring and tests never reach into
a router module for a service.
"""
from __future__ import annotations

import json
import re
import shutil
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path

from engram.paths import atomic_write_text


class SearchBus:
    """Per-app bounded search trail; never leaks across ledgers/apps.

    History persists under <derived>/history/YYYYMMDD/ as append-only JSONL
    per layer (search-memory.jsonl / search-sqlite.jsonl / search-jsonl.jsonl),
    bucketed by
    LOCAL day — a search belongs to the day it happened. Dream archives
    share the same history/ root as one timestamped folder per run. The
    log panel therefore survives page refreshes AND server restarts. It is
    a UI-convenience derived artifact — the web surface stays
    institutionally read-only toward the ledger; nothing here is a fact.

    Privacy controls (review §13.4): recording is a three-mode setting —
    ``full`` (query + slim previews, the historical default), ``anonymous``
    (shape only: mode/hits, NO query text, NO preview text), ``off`` (no
    persistence at all; the live in-memory broadcast still works). Day
    folders older than ``retention_days`` are swept on init and on
    setting changes; ``clear()`` removes every search day-folder while
    NEVER touching dream-run archives (timestamped folders). Settings
    live in ``<history>/.settings.json`` and survive restarts."""

    _CAP = 20          # live trail kept in memory (broadcast + head_seq)
    _DAYS_SCAN = 7     # how many recent day folders hydration reads
    _MODES = ("full", "anonymous", "off")
    _SETTINGS_NAME = ".settings.json"

    @classmethod
    def _default_settings(cls) -> dict:
        return {"mode": "full", "retention_days": 30}

    def __init__(self, history_dir: Path | None = None) -> None:
        self._log: list[dict] = []
        self._lock = threading.Lock()
        self._dir = history_dir
        self._reload()
        self._sweep()

    def _day_folders(self) -> list[Path]:
        """8-digit day folders ONLY — dream-run archives (timestamped
        names) and anything else under history/ are never search data."""
        if not self._dir or not self._dir.is_dir():
            return []
        return sorted(p for p in self._dir.iterdir()
                      if p.is_dir() and re.fullmatch(r"\d{8}", p.name))

    def _read_day(self, day: str) -> list[dict]:
        out: list[dict] = []
        base = self._dir / day
        if not base.is_dir():
            return out
        for f in sorted(base.glob("search-*.jsonl")):
            try:
                lines = f.read_text(encoding="utf-8").splitlines()
            except OSError:
                continue
            for ln in lines:
                try:
                    item = json.loads(ln)
                except ValueError:
                    continue
                if isinstance(item, dict) and isinstance(item.get("seq"), int):
                    out.append(item)
        return out

    def _recent(self, limit: int) -> list[dict]:
        """Newest `limit` history items across the most recent day folders,
        ordered by seq. Only 8-digit day folders are scanned — dream-run
        archives (timestamped) and any other subtree are ignored."""
        if not self._dir or not self._dir.is_dir():
            return []
        days = sorted((p.name for p in self._day_folders()),
                      reverse=True)[:self._DAYS_SCAN]
        items = [i for d in days for i in self._read_day(d)]
        items.sort(key=lambda i: i.get("seq", 0))
        return items[-limit:] if limit > 0 else items

    def _reload(self) -> None:
        self._log = self._recent(self._CAP)

    # ------------------------------------------------------- settings

    def settings(self) -> dict:
        if not self._dir:
            return self._default_settings()
        try:
            raw = json.loads(
                (self._dir / self._SETTINGS_NAME).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return self._default_settings()
        if not isinstance(raw, dict) or raw.get("mode") not in self._MODES:
            return self._default_settings()
        days = raw.get("retention_days", self._default_settings()["retention_days"])
        if isinstance(days, bool) or not isinstance(days, int) \
                or not 1 <= days <= 3650:
            days = self._default_settings()["retention_days"]
        return {"mode": raw["mode"], "retention_days": days}

    def set_settings(self, mode: str, retention_days: int) -> dict:
        if mode not in self._MODES:
            raise ValueError(f"mode must be one of {self._MODES}")
        if isinstance(retention_days, bool) \
                or not isinstance(retention_days, int) \
                or not 1 <= retention_days <= 3650:
            raise ValueError("retention_days must be an integer in [1, 3650]")
        if self._dir:
            self._dir.mkdir(parents=True, exist_ok=True)
            # atomic: a torn settings file falls back to the DEFAULT
            # (full recording) — a crash mid-write must never silently
            # widen recording past the user's chosen privacy mode
            atomic_write_text(
                self._dir / self._SETTINGS_NAME,
                json.dumps({"mode": mode, "retention_days": retention_days}))
        # a tightened setting takes effect immediately, not next restart
        self._sweep()
        return {"mode": mode, "retention_days": retention_days}

    def _sweep(self) -> int:
        """Retention: delete search day folders older than the horizon.
        Returns how many folders were removed. Dream archives untouched."""
        cfg = self.settings()
        horizon = (datetime.now(UTC).astimezone() - timedelta(
            days=cfg["retention_days"])).strftime("%Y%m%d")
        removed = 0
        for folder in self._day_folders():
            if folder.name < horizon:
                shutil.rmtree(folder, ignore_errors=True)
                removed += 1
        return removed

    def clear(self) -> int:
        """User-invoked wipe of persisted SEARCH history only (§13.4 UI
        clear). Dream archives under the same root survive; the live
        in-memory trail resets so a cleared panel shows no phantoms."""
        with self._lock:
            self._log = []
            removed = 0
            for folder in self._day_folders():
                shutil.rmtree(folder, ignore_errors=True)
                removed += 1
            return removed

    def _append_history(self, payload: dict) -> None:
        if not self._dir:
            return
        mode = self.settings()["mode"]
        if mode == "off":
            return
        # persisted copy is SLIM: the log only needs query/mode/count to
        # re-run a search (recall re-executes against live state anyway),
        # so results are capped at 3 previews × 60 chars and matched lists
        # are dropped — day files stay a few KB no matter how chatty the
        # live broadcasts are
        slim = {k: v for k, v in payload.items()
                if k not in ("results", "matched", "package_status")}
        if "results" in payload:
            results = payload["results"][:3]
            slim["results"] = [
                {**{k: v for k, v in r.items()
                    if k not in ("matched", "members")},
                 "text": str(r.get("text", ""))[:60]}
                for r in results]
            # Semantic memory payloads distinguish reliable hits from
            # weak candidates. Preserve that explicit count; legacy
            # payloads still fall back to the result-list length.
            slim.setdefault("hits", len(payload["results"]))
        if mode == "anonymous":
            # the query itself can be more sensitive than the memories it
            # matches (§13.4): keep the SHAPE (mode, layer, hit count,
            # timing) for UX value, drop every free-text field
            slim.pop("query", None)
            slim["query_chars"] = len(str(payload.get("query", "")))
            for r in slim.get("results", []):
                r["text"] = ""
                r.pop("memory_id", None)
        name = {"sqlite": "search-sqlite.jsonl",
                "jsonl": "search-jsonl.jsonl"}.get(
                    payload.get("layer"), "search-memory.jsonl")
        # LOCAL-day bucket: a search belongs to the day it happened
        day = datetime.now(UTC).astimezone().strftime("%Y%m%d")
        path = self._dir / day / name
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(slim, ensure_ascii=False) + "\n")
        except OSError:
            pass   # UI convenience only — never fail a search over it

    def publish(self, payload: dict) -> dict:
        with self._lock:
            payload["seq"] = self._log[-1]["seq"] + 1 if self._log else 1
            payload["ts"] = datetime.now(UTC).isoformat()
            self._log.append(payload)
            del self._log[:-self._CAP]
            self._append_history(payload)
        return payload

    def take(self, after_seq: int) -> list[dict]:
        with self._lock:
            return [item for item in self._log if item["seq"] > after_seq]

    def history(self, limit: int = 20) -> list[dict]:
        """Persisted trail for log hydration — may span several days."""
        with self._lock:
            shadow = list(self._log)
        items = self._recent(limit)
        if not items:
            return shadow
        return items

    def head_seq(self) -> int:
        """Current head sequence. A NEW SSE subscriber starts here, not at
        0, so a page refresh never replays past searches as if they just
        happened — only searches published after connecting light the page."""
        with self._lock:
            return self._log[-1]["seq"] if self._log else 0
