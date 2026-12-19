"""Ledger verification — one pass, every problem collected (PLAN P0-B).

Naming honesty: the ledger carries a per-event ENVELOPE CHECKSUM embedded
in a parent DAG — accidental-corruption detection, not a cryptographic
hash chain. Deliberate tamper detection is git + multi-remote territory
(decision 57/§二).

verify_ledger() never raises on ledger CONTENT — every failure mode
becomes a problem line, so the CLI can print a stable summary and exit
non-zero instead of showing ``integrity: OK`` and then a traceback.

Checks, in order: JSON parse → envelope shape → envelope checksum
(presence + match, mandatory for native v3 events) → duplicate/conflicting
ids → dangling parents (default an error; pre-migration external anchors
may be allowlisted) → parent cycles → pure payload rules → full replay
(materialized invariants) → double-replay determinism.
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from io import StringIO
from pathlib import Path

from . import replay as replay_mod
from .domain.codec import event_hash
from .domain.events import validate_event, validate_payload
from .domain.ordering import dangling_parents, topo_sort


def _parse_events(ledger_dir: Path) -> tuple[list[dict], list[str]]:
    """Scan chunks; returns (events that passed envelope+checksum, problems)."""
    problems: list[str] = []
    events: list[dict] = []
    for path in sorted(Path(ledger_dir).glob("*.jsonl")):
        # the commit boundary (P1-1.1) applies to verify too: a final line
        # without a trailing newline is an uncommitted fragment — tolerant
        # readers skip it, so verify must SAY it or the counts diverge
        raw_bytes = path.read_bytes()
        if raw_bytes and not raw_bytes.endswith(b"\n"):
            problems.append(f"{path.name}: uncommitted tail line"
                            " (no trailing newline — crash fragment or"
                            " mid-write race; repair before appending)")
        # Parse the bytes whose trailing-newline boundary was just checked.
        # A concurrent append must not make that check describe one prefix
        # while the events below come from a different read of the file.
        with StringIO(raw_bytes.decode("utf-8"), newline=None) as fh:
            for lineno, raw in enumerate(fh, 1):
                where = f"{path.name}:{lineno}"
                line = raw.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except ValueError as exc:
                    problems.append(f"{where}: invalid JSON: {exc}")
                    continue
                try:
                    validate_event(ev)
                except (ValueError, TypeError) as exc:
                    problems.append(f"{where}: envelope: {exc}")
                    continue
                where = f"{where} [{ev.get('id')}]"
                stored = ev.get("hash")
                if stored is None:
                    problems.append(f"{where}: missing envelope hash"
                                    " (native v3 events must carry one)")
                    continue
                if stored != event_hash(ev):
                    problems.append(f"{where}: envelope hash mismatch"
                                    " (corrupted or tampered line)")
                    continue
                events.append(ev)
    return events, problems


def verify_ledger(ledger_dir: Path,
                  external_parents: frozenset[str] = frozenset()) -> dict:
    """Verify a ledger directory; returns {"ok", "events", "problems"}.

    Batch protocol (§4.3 方案 B): logical checks (duplicates, closure,
    replay) run over the COMMITTED event set; members of unverified
    batches stay in the raw counts and are reported as ``uncommitted``
    (informational — they are crash orphans by construction, ignored by
    every replay, and removable only by repair/§3.2)."""
    with verified_projection(ledger_dir, external_parents) as (report, _conn, _meta):
        return report


@contextmanager
def verified_projection(ledger_dir: Path,
                        external_parents: frozenset[str] = frozenset()):
    """Yield ``(report, connection, meta)`` over one parsed event set.

    Both deterministic replays run independently in fresh databases. The
    first closes before the second starts; only the second is retained for
    read-only consumers. A failed verification exposes no projection.
    The connection belongs to this context and closes on every exit path.
    ``verify_ledger`` keeps its historical report-only API through this path.
    """
    from .domain.ordering import committed_events, purged_ids_from

    events, problems = _parse_events(Path(ledger_dir))
    committed, uncommitted = committed_events(events)
    # purge tombstones (§3.2 exception 2): ids erased by a purge_receipt
    # are sanctioned-absent — survivors may parent them exactly like
    # allowlisted pre-migration anchors
    external_parents = external_parents | purged_ids_from(committed)

    seen: dict[str, str] = {}
    for ev in committed:
        prior = seen.get(ev["id"])
        if prior is not None and prior != ev["hash"]:
            problems.append(f"{ev['id']}: conflicting duplicate event id")
        seen.setdefault(ev["id"], ev["hash"])
    # an orphan clashing with a committed retry is expected after a
    # crashed atomic batch (fresh ids on retry); it is invisible to
    # replay, so it is an uncommitted note, never a hard problem
    uncommitted_notes = []
    orphan_clashes = sorted({
        ev["id"] for ev in uncommitted if ev["id"] in seen})
    if orphan_clashes:
        uncommitted_notes.append(
            f"uncommitted orphan id clashes (ignored by replay):"
            f" {', '.join(orphan_clashes[:5])}"
            + (" …" if len(orphan_clashes) > 5 else ""))

    # parent closure: the SAME shared rule the append preflight enforces
    # (P0-0.1) — pre-migration anchors pass only through the allowlist
    for eid, parent in dangling_parents(committed, external_parents):
        problems.append(f"{eid}: dangling parent {parent!r}")

    ordered: list[dict] = []
    try:
        ordered = topo_sort(committed)
    except ValueError as exc:
        problems.append(str(exc))
    for ev in ordered:
        try:
            validate_payload(ev)
        except (ValueError, TypeError) as exc:
            problems.append(str(exc))

    hashes: set[str] = set()
    retained, retained_meta = None, None
    try:
        for round_index in range(2):
            conn = sqlite3.connect(":memory:")
            try:
                meta = replay_mod.materialize_events(committed, conn)
                hashes.add(meta["state_hash"])
                if round_index == 1 and not problems and len(hashes) == 1:
                    retained, retained_meta = conn, meta
            except Exception as exc:  # noqa: BLE001 — verifier collects, never raises
                problems.append(f"replay failed: {exc}")
                break
            finally:
                if conn is not retained:
                    conn.close()
        if len(hashes) > 1:
            problems.append("non-deterministic replay"
                            " (state hash differs between rounds)")
        report = {"ok": not problems, "events": len(events),
                  "committed": len(committed),
                  "uncommitted": len(uncommitted),
                  "uncommitted_notes": uncommitted_notes,
                  "problems": problems}
        if retained is not None:
            retained.execute("PRAGMA query_only=ON")
        yield report, retained, retained_meta
    finally:
        if retained is not None:
            retained.close()


# -- back-compat shims (older callers/tests) ------------------------------

def verify_integrity(ledger_dir: Path) -> list[str]:
    """Envelope-checksum problems ONLY (strict subset of verify_ledger —
    a tampered event also cascades into dangling parents, which belong
    to the full report, not this shim)."""
    problems: list[str] = []
    for path in sorted(Path(ledger_dir).glob("*.jsonl")):
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                try:
                    ev = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(ev, dict) or "id" not in ev:
                    continue
                stored = ev.get("hash")
                if stored is None:
                    problems.append(f"{ev['id']}: missing envelope hash")
                elif stored != event_hash(ev):
                    problems.append(f"{ev['id']}: envelope hash mismatch"
                                    " (corrupted or tampered line)")
    return problems


def verify_deterministic(ledger_dir: Path, rounds: int = 2) -> bool:
    """Replay twice; the state hash must be identical (decision 45)."""
    hashes: set[str] = set()
    try:
        for _ in range(rounds):
            conn, meta = replay_mod.replay(Path(ledger_dir))
            conn.close()
            hashes.add(meta["state_hash"])
    except Exception:  # noqa: BLE001 — determinism check reports, never raises
        return False
    return len(hashes) == 1
