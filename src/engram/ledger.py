"""Chunked append-only JSONL ledger: the physical source of truth (v3).

Decisions implemented here:
- 44 chunked monthly files, 10k-line rollover, order-insensitive events
- canonical content addressing (sorted keys, compact separators) — never
  hash .sqlite bytes
- every appended line carries its own envelope hash for accidental-corruption
  detection (deliberate tamper detection is git+remote territory, decision 57/§二)
- PLAN P0-A: appends run under a cross-process lock; every batch is
  preflight-replayed in memory before a single byte is written, so a
  successful append is always immediately replayable
- review P0-0.1/0.2/0.3: parents must close over existing ∪ batch ids
  (explicit external_parents allowlist for pre-migration anchors);
  timestamps are validated (ISO-8601 + timezone) on read and
  canonicalized to one UTC rendering on write; NaN/Infinity are refused
"""
from __future__ import annotations

import hashlib
import json
import os
import uuid
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from .domain.codec import canonical_json, event_hash, payload_content_json
from .domain.events import normalize_payload_timestamps, validate_event
from .domain.ordering import heads_from_events
from .domain.times import normalize_ts
from .paths import db_path as _default_db_path

MAX_LINES_PER_CHUNK = 10_000
LOCK_TIMEOUT_S = 30.0


def utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _count_lines(path: Path) -> int:
    with path.open("r", encoding="utf-8") as fh:
        return sum(1 for _ in fh)


# --------------------------------------------------------------- append lock

def _lock_path(ledger_dir: Path) -> Path:
    # The lock guards WRITES to the ledger, so its identity must derive
    # from the ledger path ALONE — never from a derived root, or writers
    # passing different --derived-root values would lock different files
    # and mutual exclusion would silently evaporate (PLAN P0-A). It sits
    # OUTSIDE the ledger directory so the synced surface stays pure JSONL.
    # Leading dots are stripped first: a ledger dir that is itself hidden
    # (`.demo-ledger`) must not produce a double-dotted lock name.
    return ledger_dir.parent / f".{ledger_dir.name.lstrip('.')}.append.lock"


@contextmanager
def append_lock(ledger_dir: Path, timeout: float = LOCK_TIMEOUT_S):
    """Advisory cross-process append lock (one byte of a lock file).

    Shared by the CLI, the skill wrapper, and any future writer. The
    byte-lock primitive lives in ``paths.byte_lock`` — the same code the
    Dream task lock uses — so lock semantics can never drift between the
    two."""
    from .paths import byte_lock

    with byte_lock(_lock_path(Path(ledger_dir)), timeout,
                   busy="append"):
        yield


class StaleProjectionError(ValueError):
    """A conditional write was based on a generation that has since changed."""


def append_events(ledger_dir: Path, events: list[dict],
                  now: datetime | None = None,
                  external_parents: frozenset[str] | set[str] = frozenset(),
                  idempotent: bool = False,
                  atomic_batch: bool = False,
                  outcome: dict | None = None,
                  expected_fingerprint: str | None = None,
                  locations: dict | None = None
                  ) -> list[Path]:
    """Append a preflight-validated batch (PLAN P0-A; review §5.5, 方案 A).

    Optional ``outcome`` receives actual ``appended``/``duplicate`` IDs from
    the locked writer decision, excluding protocol markers, after durable
    success. Existing callers still receive the touched paths.

    An optional expected_fingerprint protects decisions based on a snapshot
    from concurrent writers. Compare under the append lock, before preflight.
    If requested, locations maps newly written IDs to (chunk, byte offset)
    after fsync, for point reads without a full projection rebuild.

    Contract, honestly stated:
    - every event passes the shared envelope + payload rulebook and a full
      in-memory replay of existing ∪ new BEFORE any byte is written — a
      REJECTED batch leaves the ledger byte-identical (write-ahead
      atomicity of the validation, not of the write);
    - new parents must close over existing ids ∪ batch ids, except for
      explicitly allowlisted pre-migration anchors (``external_parents``)
      — the same rule verify_ledger applies (P0-0.1);
    - timestamps are canonicalized to ``YYYY-MM-DDTHH:MM:SS.mmmZ`` inside
      the lock, before hashing, so replay's string comparisons are sound;
    - events with ``parents is None`` get the current heads resolved
      INSIDE the lock (no compute-then-write race);
    - chunk selection, 10k rollover and heads all happen in the same
      critical section; lines are serialized before any file opens, then
      written with one open() per chunk followed by flush + fsync.

    ``idempotent=True`` (candidate path, review §4.1/§7.4, T13): an event
    whose id already exists — in the ledger or earlier in this batch — is
    SKIPPED when kind + canonical payload match, and REFUSED when they
    differ (key reuse is a conflict, never a silent rewrite). ts/parents
    legitimately differ between retries, so the envelope hash is not the
    comparison. Retries therefore add zero logical events; the check runs
    under the append lock, so concurrent identical submissions collapse
    to the one that wins the lock.

    ``atomic_batch=True`` (§4.3 方案 B, T4): every event's payload is
    tagged with a fresh ``batch_id`` and ONE trailing ``batch_commit``
    marker (count + digest over the members) closes the batch. Replay,
    preflight, and heads then see the batch ALL-OR-NOTHING: a crash
    before the marker lands leaves the member lines on disk but OUT of
    every logical view — a torn semantic unit (e.g. supersede without
    its replacement) can never surface. Heads computation ignores
    uncommitted batch members, so the next append parents cleanly
    around crash orphans; a retry with fresh ids coexists with its
    orphans without duplicate-id conflicts (the orphans are invisible).

    What is NOT guaranteed without ``atomic_batch``: crash atomicity. A
    crash between preflight and fsync can leave a prefix of the batch on
    disk (worst case a torn final line, which scan_events reports);
    committed bytes are never rewritten. With ``atomic_batch`` the
    on-disk prefix is ignored (never truncated — repair/§3.2 stays the
    only sanctioned physical write).
    """
    ledger_dir = Path(ledger_dir)
    ledger_dir.mkdir(parents=True, exist_ok=True)
    # lazy imports: replay/projection.checkpoint import this module back
    from .projection import checkpoint as checkpoint_mod
    from .replay import preflight_append

    with append_lock(ledger_dir), ExitStack() as preflight_resources:
        # checkpoint fast path (P1-1.2): a prefix-verified checkpoint
        # vouches for the existing bytes, so heads come from it and the
        # O(n) scan happens only on fallback
        db_path = _default_db_path(ledger_dir)
        cp = checkpoint_mod.load_checkpoint(db_path)
        if cp is not None and not checkpoint_mod.validate_prefixes(
                ledger_dir, cp):
            cp = None
        if cp is not None and not checkpoint_mod.covers_ledger(
                ledger_dir, cp):
            # Bytes beyond a recorded prefix: a torn crash fragment or a
            # committed-but-unmaintained batch. Checkpoint heads are stale
            # either way, and a fragment would be BURIED under the new
            # lines (one unrepairable garbage line). The strict full scan
            # below refuses torn tails outright and sees every event.
            cp = None
        proof = None
        if cp is not None:
            # Heads and preflight must use one fully verified, exclusively
            # owned generation, even if the disk cache is replaced afterwards.
            proof = checkpoint_mod.verified_preflight_copy(cp, db_path)
            if proof is None:
                cp = None
            else:
                preflight_resources.callback(proof.close)
        existing: list[dict] | None = None
        heads = list(proof.heads) if proof is not None else None
        if heads is None:
            existing = list(scan_events(ledger_dir))
            # heads consider ONLY committed events: members of an
            # unverified (crash-orphan) batch must not become parents of
            # the next batch — the orphans are invisible by protocol
            from .domain.ordering import committed_events
            heads = heads_from_events(committed_events(existing)[0])
        if expected_fingerprint is not None:
            from .projection.digest import ledger_fingerprint

            current = cp["ledger_fingerprint"] if proof is not None else ledger_fingerprint(
                committed_events(existing)[0])
            if current != expected_fingerprint:
                raise StaleProjectionError("Ledger changed while preparing append")
        known_content: dict[str, tuple[str, str]] | None = None
        if idempotent:
            # kind + canonical payload is the retry-identity comparison:
            # ts and parents legitimately differ between retries, so the
            # envelope hash cannot be (T13)
            # content comparison ignores the batch_id writer tag (a retry
            # gets a fresh tag; the business content is what identifies it)
            from .domain.ordering import committed_events
            wanted_ids = {e["id"] for e in events if isinstance(e.get("id"), str)}
            # The committed JSONL is authoritative even on the checkpoint
            # path. Only canonicalize payloads that could match this retry.
            if existing is None:
                existing = list(scan_events(ledger_dir))
            known_content = {
                ev["id"]: (ev["kind"], payload_content_json(ev["payload"]))
                for ev in committed_events(existing)[0] if ev["id"] in wanted_ids}
        skipped: list[str] = []
        prepared: list[dict] = []
        last_id: str | None = None    # batch events chain one-by-one
        batch_id = f"b-{uuid.uuid4().hex[:12]}" if atomic_batch else None
        for raw in events:
            ev = dict(raw)
            from .provenance import writer_context
            provenance = dict(writer_context.get() or {})
            if ev.get("kind") in {"session_start", "checkpoint", "session_note"} \
                    and provenance.get("machine_id"):
                payload = dict(ev.get("payload") or {})
                payload.setdefault("machine_id", provenance["machine_id"])
                ev["payload"] = payload
                raw["payload"] = payload
            if ev.get("parents") is None:
                # head-parenting resolved INSIDE the lock; subsequent
                # None-parent events chain onto their batch predecessor
                # instead of fanning out as parentless roots (PLAN P0-A)
                ev["parents"] = [last_id] if last_id else list(heads)
                raw["parents"] = ev["parents"]   # caller sees the resolution
            validate_event(ev)
            # canonicalize timestamps BEFORE hashing: one UTC rendering,
            # so lexicographic == chronological on every comparison site
            ev["ts"] = normalize_ts(ev["ts"])
            raw["ts"] = ev["ts"]
            ev["payload"] = normalize_payload_timestamps(ev["kind"],
                                                         ev["payload"])
            raw["payload"] = ev["payload"]
            ev.setdefault("actor", "agent")
            if known_content is not None:
                prev = known_content.get(ev["id"])
                if prev is not None:
                    if prev != (ev["kind"],
                                payload_content_json(ev["payload"])):
                        raise ValueError(
                            f"idempotency conflict: {ev['id']} already exists"
                            " with different content (idempotency key reuse?)")
                    skipped.append(ev["id"])
                    # a skipped id is still a valid chain anchor: it
                    # exists in the ledger, so parent closure holds
                    last_id = ev["id"]
                    continue
                known_content[ev["id"]] = (ev["kind"],
                                           payload_content_json(ev["payload"]))
            if batch_id is not None:
                # §4.3 方案 B: membership lives in the hashed payload
                # (own copy — the caller never sees writer machinery)
                ev["payload"] = {**ev["payload"], "batch_id": batch_id}
            if provenance:
                ev["provenance"] = provenance
            ev["hash"] = event_hash(ev)
            prepared.append(ev)
            last_id = ev["id"]

        if not prepared:
            # every event was an identical retry: nothing to write, and
            # the derived cache is already current by definition
            if outcome is not None:
                outcome.update(appended=[], duplicate=skipped)
            return []

        if batch_id is not None:
            # the batch_commit marker closes the batch: count + digest
            # over the prepared members, parented to the last one so
            # the whole batch is one parent-chain (frontier-provable)
            from .domain.events import make_event_id
            from .domain.ordering import batch_digest

            marker = {
                "id": make_event_id("batch_commit"),
                "parents": [last_id],
                "kind": "batch_commit",
                "ts": prepared[-1]["ts"],
                "actor": prepared[-1].get("actor", "agent"),
                "payload": {"batch_id": batch_id,
                            "count": len(prepared),
                            "digest": batch_digest(prepared)},
            }
            if prepared[-1].get("provenance"):
                marker["provenance"] = dict(prepared[-1]["provenance"])
            validate_event(marker)
            marker["hash"] = event_hash(marker)
            prepared.append(marker)

        # preflight: the frontier-proven fast path (P1-1.2) applies the
        # batch to an in-memory copy of the covered projection — same
        # _apply_event rules, verified row scan + O(delta) reducer work; anything
        # unprovable (explicit parents, allowlists, offline shapes, stale
        # cache) takes the full genesis replay below. Duplicate ids
        # INSIDE the batch also force the full path: the batch chains
        # one-by-one, so a repeated id fakes a self-parent chain the
        # frontier proof cannot distinguish from a real one — only
        # topo_sort's conflicting-duplicate rule gives the honest answer.
        fast = (proof is not None
                and not external_parents
                and len({e["id"] for e in prepared}) == len(prepared)
                and proof.preflight(prepared))
        # A failed/unprovable delta must release its possibly modified copy
        # BEFORE genesis replay. ExitStack also covers preparation errors and
        # the all-duplicate early return above, where this line is not reached.
        preflight_resources.close()
        if not fast:
            if existing is None:
                existing = list(scan_events(ledger_dir))
            preflight_append(existing, prepared,
                             external_parents=frozenset(external_parents))

        # serialize everything (and assign chunks) before opening files;
        # chunk planning works on VIRTUAL line counts — the files do not
        # exist yet, so disk counts alone cannot decide rollover
        plan: list[tuple[Path, list[str]]] = []
        planned_counts: dict[Path, int] = {}

        def _chunk_lines(path: Path) -> int:
            if path in planned_counts:
                return planned_counts[path]
            return _count_lines(path) if path.exists() else 0

        def _next_chunk(now_dt: datetime) -> Path:
            stem = f"{now_dt:%Y-%m}"
            base = ledger_dir / f"{stem}.jsonl"
            if _chunk_lines(base) < MAX_LINES_PER_CHUNK:
                return base
            idx = 1
            while True:
                nxt = ledger_dir / f"{stem}-{idx:03d}.jsonl"
                if _chunk_lines(nxt) < MAX_LINES_PER_CHUNK:
                    return nxt
                idx += 1

        chunk = _next_chunk(now or datetime.now(UTC))
        line_count = _chunk_lines(chunk)
        for ev in prepared:
            line = canonical_json(ev)
            if "\n" in line:
                raise ValueError("canonical json must be single-line")
            if plan and plan[-1][0] == chunk:
                plan[-1][1].append(line)
            else:
                plan.append((chunk, [line]))
            line_count += 1
            planned_counts[chunk] = line_count
            if line_count >= MAX_LINES_PER_CHUNK:
                chunk = _next_chunk(now or datetime.now(UTC))
                line_count = _chunk_lines(chunk)

        touched: list[Path] = []
        written = {}
        sequence = iter(prepared)
        for path, lines in plan:
            with path.open("a", encoding="utf-8", newline="\n") as fh:
                if locations is not None:
                    offset = fh.tell()
                    for line in lines:
                        written[next(sequence)["id"]] = (path.name, offset)
                        offset += len(line.encode("utf-8")) + 1
                fh.write("".join(line + "\n" for line in lines))
                fh.flush()
                os.fsync(fh.fileno())
            touched.append(path)

        if locations is not None:
            locations.update(written)
        if outcome is not None:
            outcome.update(
                appended=[ev["id"] for ev in prepared
                          if ev["kind"] != "batch_commit"],
                duplicate=skipped)

    # OUTSIDE the lock (review §4.2 step 13): best-effort maintenance of
    # the derived projection + checkpoint. Failure is never the writer's
    # problem — a stale cache just means the next replay/verify does full
    # work. A fallback-shaped append ALSO refreshes the cache with a full
    # replay, so one non-provable batch cannot poison every later fast
    # path with a stale checkpoint.
    cache_existed = cp is not None or db_path.is_file()
    if fast:
        try:
            maintained = checkpoint_mod.maintain(ledger_dir, db_path)
            if maintained is not None:
                maintained[0].close()   # never leak the file handle: a
        except Exception:  # noqa: BLE001, S110 — cache maintenance is
            pass           # best-effort by contract; the ledger is already
    elif cache_existed:    # durable and the next replay does full work
        try:
            refreshed = replay_full_cache(ledger_dir, db_path)
            if refreshed is not None:
                refreshed[0].close()
        except Exception:  # noqa: BLE001, S110
            pass
    return touched


def replay_full_cache(ledger_dir: Path, db_path: Path):
    """Genesis replay into the persistent cache + checkpoint write (the
    fallback maintenance for non-provable batches). Best-effort caller."""
    from .replay import replay as _replay
    return _replay(ledger_dir, db_path=db_path)


def find_uncommitted_tail(ledger_dir: Path) -> tuple[Path, int] | None:
    """The sanctioned repair target (review §3.2 exception 1): when the
    LAST chunk's final line has no trailing newline it is an uncommitted
    crash fragment — never an event. Returns ``(chunk, committed_length)``
    (the byte length up to and including the last newline), or None when
    every line is committed."""
    paths = sorted(Path(ledger_dir).glob("*.jsonl"))
    if not paths:
        return None
    path = paths[-1]
    data = path.read_bytes()
    if not data or data.endswith(b"\n"):
        return None
    return path, data.rfind(b"\n") + 1


def repair_uncommitted_tail(ledger_dir: Path) -> dict:
    """Truncate an uncommitted crash fragment to the last newline, under
    the append lock (mutual exclusion with writers). This is the ONLY
    code path allowed to shorten a chunk: it removes bytes that were
    never a committed event. Returns a report dict; ``fragment=False``
    means nothing needed repair."""
    ledger_dir = Path(ledger_dir)
    with append_lock(ledger_dir):
        found = find_uncommitted_tail(ledger_dir)
        if found is None:
            return {"fragment": False}
        path, committed = found
        size = path.stat().st_size
        with path.open("r+b") as fh:
            fh.truncate(committed)
            fh.flush()
            os.fsync(fh.fileno())
    return {"fragment": True, "chunk": path.name,
            "dropped_bytes": size - committed,
            "committed_bytes": committed}


def scan_events(ledger_dir: Path, *, tolerate_uncommitted_tail: bool = False):
    """Yield every event from every chunk; invalid lines raise with location.

    ``tolerate_uncommitted_tail`` implements the reader-side commit
    boundary (review §5.4/§1.1): the writer emits every line with a
    trailing newline inside one write, so a final line WITHOUT one is an
    uncommitted crash/concurrency fragment — never an event. Tolerant
    readers (replay, web snapshot, watcher) skip it; verify and the
    append path stay strict and surface it.
    """
    for ev, _chunk, _line, _offset in iter_ledger_entries(
            ledger_dir, tolerate_uncommitted_tail=tolerate_uncommitted_tail):
        yield ev


def iter_ledger_entries(ledger_dir: Path, *, tolerate_uncommitted_tail: bool = False,
                        captured_chunks: list[dict] | None = None):
    """Yield ``(event, chunk_name, line, byte_offset)`` for every committed
    line, scanning chunks in sorted order. byte_offset is the position of
    the line's first byte inside its chunk file — the anchor for point
    reads (ledger_locations). Binary iteration keeps offsets exact even
    with multi-byte UTF-8 content. If supplied, ``captured_chunks`` receives
    hashes and boundaries of exactly the complete bytes consumed by this
    iteration, including blank lines and excluding an uncommitted tail.
    No later live-file scan is needed to bind a persistent projection.
    """
    paths = sorted(Path(ledger_dir).glob("*.jsonl"))
    last_index = len(paths) - 1
    for path_index, path in enumerate(paths):
        offset = 0
        line_count = 0
        hasher = hashlib.sha256() if captured_chunks is not None else None
        with path.open("rb") as fh:
            for lineno, raw in enumerate(fh, 1):
                if not raw.endswith(b"\n"):
                    if tolerate_uncommitted_tail and path_index == last_index:
                        break            # uncommitted fragment, not an event
                    raise ValueError(
                        f"{path.name}:{lineno}: uncommitted tail line"
                        " (no trailing newline — crash fragment or"
                        " mid-write race; repair before appending)")
                offset += len(raw)
                line_count = lineno
                if hasher is not None:
                    hasher.update(raw)
                line = raw.decode("utf-8").strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"{path.name}:{lineno}: invalid JSON: {exc}") from exc
                validate_event(ev)
                yield ev, path.name, lineno, offset - len(raw)
        if captured_chunks is not None:
            captured_chunks.append({"name": path.name, "size": offset,
                                    "sha256": "sha256:" + hasher.hexdigest(),
                                    "lines": line_count})
