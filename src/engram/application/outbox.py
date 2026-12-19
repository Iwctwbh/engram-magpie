"""Durable, local submission storage (ADR 0020), separate from fact authority.

Writers hold the outbox byte lock before taking a ledger append lock. SQLite
transactions protect whole submission groups; no transaction is held open
while appending to the ledger. A crash in that gap leaves a reconcilable pending
group. Read-only inspection neither creates this database nor migrates queues.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from .. import paths
from ..domain.codec import canonical_json

_SCHEMA = """
CREATE TABLE IF NOT EXISTS submissions (
    submission_id TEXT PRIMARY KEY,
    content_digest TEXT NOT NULL,
    document TEXT NOT NULL,
    event_ids TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_error TEXT
);
CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS migrations (source_digest TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS purged_targets (target TEXT PRIMARY KEY);
"""


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def db_path(ledger_dir: Path) -> Path:
    return paths.outbox_root(ledger_dir) / "submissions.sqlite3"


def lock(ledger_dir: Path):
    root = paths.outbox_root(ledger_dir)
    # Installer intentionally leaves the user's hub repository untouched.
    # A local ignore inside our owned directory protects SQLite journals and
    # the lock as well as the database during ordinary `git add` in that hub.
    ignore = root / ".gitignore"
    if not ignore.is_file():
        paths.atomic_write_text(ignore, "*\n")
    return paths.byte_lock(root / ".write.lock",
                           timeout=30.0, busy="candidate outbox")


class Store:
    """Small transaction boundary shared by submit, flush, migration and purge."""

    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn

    def rows(self, states=("pending", "quarantined")) -> list[dict]:
        marks = ",".join("?" for _ in states)
        return [dict(row) for row in self.conn.execute(
            f"SELECT * FROM submissions WHERE state IN ({marks}) ORDER BY rowid", states)]

    def get(self, submission_id: str) -> dict | None:
        row = self.conn.execute("SELECT * FROM submissions WHERE submission_id=?",
                                (submission_id,)).fetchone()
        return dict(row) if row else None

    def add(self, submission_id: str, document: dict, event_ids: list[str], *,
            content_digest: str, state="pending", error=None) -> dict:
        existing = self.get(submission_id)
        if existing is not None:
            if existing["content_digest"] != content_digest:
                raise ValueError("idempotency conflict: submission reused for different content")
            return existing
        now = now_iso()
        with self.conn:
            self.conn.execute(
                "INSERT INTO submissions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (submission_id, content_digest, canonical_json(document),
                 canonical_json(event_ids), state, now, now, error))
        return self.get(submission_id)

    def update(self, submission_id: str, state: str, error=None, *, erase=False) -> None:
        with self.conn:
            self.conn.execute(
                "UPDATE submissions SET state=?, last_error=?, updated_at=?,"
                " document=CASE WHEN ? THEN '{}' ELSE document END WHERE submission_id=?",
                (state, error, now_iso(), int(erase), submission_id))

    def budget(self) -> dict:
        row = self.conn.execute("SELECT value FROM metadata WHERE key='budget'").fetchone()
        return json.loads(row[0]) if row else {"actors": {}}

    def save_budget(self, state: dict) -> None:
        with self.conn:
            self.conn.execute("INSERT OR REPLACE INTO metadata VALUES ('budget', ?)",
                              (canonical_json(state),))

    def migrated(self, source_digest: str) -> bool:
        return self.conn.execute("SELECT 1 FROM migrations WHERE source_digest=?",
                                 (source_digest,)).fetchone() is not None

    def record_migration(self, source_digest: str) -> None:
        with self.conn:
            self.conn.execute("INSERT OR IGNORE INTO migrations VALUES (?)", (source_digest,))

    def purged_targets(self) -> frozenset[str]:
        return frozenset(row[0] for row in self.conn.execute("SELECT target FROM purged_targets"))

    def block_targets(self, targets) -> None:
        with self.conn:
            self.conn.executemany("INSERT OR IGNORE INTO purged_targets VALUES (?)",
                                  [(target,) for target in targets])


@contextmanager
def open_store(ledger_dir: Path):
    """Caller owns ``lock``; this function owns the SQLite connection."""
    target = db_path(ledger_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(target, timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("PRAGMA synchronous=EXTRA")
        conn.execute("PRAGMA secure_delete=ON")
        conn.executescript(_SCHEMA)
        yield Store(conn)
    finally:
        conn.close()


def read_rows(ledger_dir: Path, states=("pending", "quarantined")) -> list[dict]:
    target = db_path(ledger_dir)
    if not target.is_file():
        return []
    conn = sqlite3.connect(target.resolve().as_uri() + "?mode=ro", uri=True, timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        return Store(conn).rows(states)
    finally:
        conn.close()


def inspect_references(store: Store, targets: frozenset[str], references) -> dict:
    return inspect_rows(store.rows(), targets, references)


def inspect_rows(rows: list[dict], targets: frozenset[str], references) -> dict:
    """Classify whole groups; malformed bodies remain explicitly uncovered."""
    matched, uncovered = [], []
    for row in rows:
        try:
            document = json.loads(row["document"])
            candidates = document["candidates"]
            if not isinstance(candidates, list) or not candidates:
                raise ValueError("missing candidates")
            payloads = [item["payload"] for item in candidates]
            if not all(isinstance(payload, dict) for payload in payloads):
                raise ValueError("invalid payload")
        except (ValueError, TypeError, KeyError):
            uncovered.append(row["submission_id"])
            continue
        if any(references(payload, targets) for payload in payloads):
            matched.append(row["submission_id"])
    return {"matched": matched, "uncovered": uncovered}


def erase_references(store: Store, targets: frozenset[str], references) -> dict:
    report = inspect_references(store, targets, references)
    for submission_id in report["matched"]:
        store.update(submission_id, "cancelled", "cancelled by explicit purge", erase=True)
    return {"cancelled": report["matched"], "uncovered": report["uncovered"]}
