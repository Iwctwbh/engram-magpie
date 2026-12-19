"""App-level ledger watcher: one change detector, many subscribers
(review §13.1 / P0-0.5).

Before this existed, every SSE client re-parsed and re-hashed the WHOLE
ledger every 0.5s — O(clients × events × 2 polls/s) — and every scan
overlapping an append broadcast a fake ``error`` event (a torn mid-write
line is transient, not a problem).

Design:

- a single daemon thread polls a CHEAP change token — the multiset of
  ``(name, size, mtime_ns)`` per chunk. stat() is not an integrity
  proof, it is only the trigger; the token never gates correctness;
- on token change the watcher does the ONE expensive thing:
  ``snapshots.refresh()`` — full scan, fingerprint, replay, graph build;
- subscribers (SSE handlers, on their own event loops) receive a
  notification only AFTER the new snapshot generation is live, so
  ``snapshots.get()`` immediately after a message is already current;
- mid-write transients (scan raising on a torn tail line) are retried
  silently; only a PERSISTENT failure — the same error surviving
  ``persistent_failure_ticks`` consecutive polls — is surfaced, once per
  distinct error string, until a generation succeeds again.

mtime/size granularity is irrelevant to safety: a missed or spurious
token change at worst causes (or skips) one redundant refresh.
"""
from __future__ import annotations

import asyncio
import threading
from pathlib import Path

POLL_S = 0.5
PERSISTENT_FAILURE_TICKS = 10      # 10 polls ≈ 5s at the default cadence


class LedgerWatcher:
    def __init__(self, snapshots, ledger_dir: Path,
                 poll_s: float = POLL_S,
                 persistent_failure_ticks: int = PERSISTENT_FAILURE_TICKS):
        self._snapshots = snapshots
        self.ledger_dir = Path(ledger_dir)
        self._poll_s = poll_s
        self._ticks_to_surface = persistent_failure_ticks
        self._stop = threading.Event()
        self._lifecycle_lock = threading.RLock()
        self._epoch = 0
        self._started = False
        self._thread: threading.Thread | None = None
        self._subscribers: list[tuple[asyncio.AbstractEventLoop,
                                      asyncio.Queue]] = []
        self._sub_lock = threading.Lock()
        self._token = self._stat_token()
        self._fail_streak = 0
        self._last_error: str | None = None
        self._error_sent = False
        self._published_fp: str | None = None

    # -- change token ------------------------------------------------------
    def _stat_token(self) -> tuple:
        try:
            entries = []
            for p in sorted(self.ledger_dir.glob("*.jsonl")):
                st = p.stat()
                entries.append((p.name, st.st_size, st.st_mtime_ns))
            return tuple(entries)
        except OSError:
            return ()               # unreadable now; retry next poll

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> None:
        with self._lifecycle_lock:
            if self._snapshots.closed:
                raise RuntimeError("snapshot manager is closed")
            if self._thread is not None and self._thread.is_alive():
                if self._stop.is_set():
                    raise RuntimeError("watcher is still stopping")
                return
            epoch = self._epoch
        # seed the published generation from the current snapshot (the
        # app lifespan refreshes before starting the watcher): otherwise
        # the first no-op refresh — e.g. a torn fragment absorbed by the
        # tolerant scan — would masquerade as a generation change
        try:
            initial_fp = self._snapshots.get().fingerprint
        except Exception:  # noqa: BLE001 — seed is best-effort
            if self._snapshots.closed:
                raise RuntimeError("snapshot manager is closed") from None
            initial_fp = None
        with self._lifecycle_lock:
            if epoch != self._epoch:
                return  # a concurrent stop/start superseded this slow seed
            if self._snapshots.closed:
                raise RuntimeError("snapshot manager is closed")
            if self._started:
                # A stopped build may have updated the manager without a
                # notification. Reconcile once; never seed away that change.
                self._token = None
                self._published_fp = None
            else:
                self._published_fp = initial_fp
            self._started = True
            self._fail_streak = 0
            self._last_error = None
            self._error_sent = False
            self._stop.clear()
            self._epoch += 1
            self._thread = threading.Thread(
                target=self._run, name="engram-ledger-watcher", daemon=True)
            self._thread.start()

    def stop(self) -> None:
        with self._lifecycle_lock:
            self._stop.set()
            self._epoch += 1  # invalidates callbacks queued by this run
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=self._poll_s * 4 + 2.0)
        with self._lifecycle_lock:
            if self._thread is thread and (thread is None or not thread.is_alive()):
                self._thread = None

    def _run(self) -> None:
        while not self._stop.wait(self._poll_s):
            if self._snapshots.closed:
                return
            token = self._stat_token()
            if token == self._token:
                continue            # the common case: nothing happened
            try:
                snap = self._snapshots.refresh()
            except Exception as exc:  # noqa: BLE001 — watcher retries, never dies
                if self._stop.is_set() or self._snapshots.closed:
                    return
                self._on_failure(exc)
                continue             # token NOT committed: keep retrying
            # commit the token only on success — a failed refresh must
            # keep retrying every poll, which is what lets transient
            # mid-write races heal while persistent failures surface
            with self._lifecycle_lock:
                if self._stop.is_set() or self._snapshots.closed:
                    return
                self._token = token
                self._on_success(snap)

    def _on_success(self, snap) -> None:
        if self._stop.is_set() or self._snapshots.closed:
            return
        self._fail_streak = 0
        self._error_sent = False
        self._last_error = None
        # publish only REAL generations: with the tolerant reader-side
        # commit boundary (P1-1.1) a torn fragment refreshes to the SAME
        # fingerprint — that is absorption, not an event, and mtime-only
        # touches must not wake subscribers either
        if snap.fingerprint != self._published_fp:
            self._published_fp = snap.fingerprint
            self._publish(("snapshot", snap.fingerprint, snap.event_count))

    def _on_failure(self, exc: Exception) -> None:
        if self._stop.is_set() or self._snapshots.closed:
            return
        text = str(exc)
        if text != self._last_error:
            self._last_error = text    # a NEW failure restarts the streak
            self._fail_streak = 0
            self._error_sent = False
        self._fail_streak += 1
        if self._fail_streak >= self._ticks_to_surface and not self._error_sent:
            self._error_sent = True
            self._publish(("error", text))

    # -- subscriber bus ------------------------------------------------------
    def subscribe(self) -> asyncio.Queue:
        """Register the calling async task for change notifications.
        Must be called from a running event loop (the SSE handler's)."""
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue(maxsize=64)
        with self._sub_lock:
            self._subscribers.append((loop, queue))
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        with self._sub_lock:
            self._subscribers = [(lo, q) for lo, q in self._subscribers
                                 if q is not queue]

    def _publish(self, message: tuple) -> None:
        with self._lifecycle_lock:
            if self._stop.is_set() or self._snapshots.closed:
                return
            epoch = self._epoch
        with self._sub_lock:
            subscribers = list(self._subscribers)
        for loop, queue in subscribers:
            def _put(q=queue):
                with self._lifecycle_lock:
                    if self._stop.is_set() or epoch != self._epoch or self._snapshots.closed:
                        return
                    try:
                        q.put_nowait(message)
                    except asyncio.QueueFull:
                        pass        # a slow client catches up via heartbeat
            try:
                loop.call_soon_threadsafe(_put)
            except RuntimeError:
                pass                # loop already closed — drop silently
