"""Dependency-free Dream package validation and hot-view assembly.

Both the CLI consumer and the optional Web surface use this module, so the
definition of ``fresh`` cannot drift between the two entry points.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

from . import semantic_input
from .domain.codec import content_sha256
from .fingerprints import content_hash, memory_state_hash
from .paths import packages_dir


@dataclass
class Snapshot:
    """What ``package_state``/``hot_view`` need from a replay: the live
    connection plus ledger identity (fingerprint/state hash/event count)."""
    conn: object
    fingerprint: str
    state_hash: str
    event_count: int


def snapshot_from_meta(conn, meta) -> Snapshot:
    """Build the snapshot from a replay's ``meta`` dict — the four call
    sites (adjudication, consumer, scheduling, audit) built it by hand."""
    return Snapshot(conn=conn, fingerprint=meta["ledger_fingerprint"],
                    state_hash=meta["state_hash"],
                    event_count=int(meta["event_count"]))

PACKAGE_SCHEMA_VERSION = 3


def _current_member_states(snapshot) -> dict[str, str]:
    return {
        mid: memory_state_hash(
            memory_id=mid, text=text, level=level, status=status,
            scope=scope, memory_type=mtype, semantic_key=semantic_key,
            source=source)
        for mid, text, level, status, scope, mtype, semantic_key, source
        in snapshot.conn.execute(
            "SELECT memory_id, text, level, status, scope, type, semantic_key,"
            " source"
            " FROM memory_nodes WHERE status IN ('active','disputed')")
    }


def _package_member_states(pkg: dict) -> dict[str, str] | None:
    recorded: dict[str, str] = {}
    for row in pkg.get("rows", []):
        if not isinstance(row, dict):
            return None
        hashes = row.get("membership_state_hashes")
        if not isinstance(hashes, dict):
            return None
        for mid in row.get("membership") or []:
            digest = hashes.get(mid)
            if not isinstance(digest, str) or not digest:
                return None
            if mid in recorded and recorded[mid] != digest:
                return None
            recorded[mid] = digest
    return recorded


def _package_semantic_member_states(pkg: dict) -> dict[str, str] | None:
    """Read strict v3 member bindings; never derive them from legacy data."""
    recorded: dict[str, str] = {}
    for row in pkg.get("rows", []):
        if not isinstance(row, dict):
            return None
        hashes = row.get("membership_semantic_hashes")
        if not isinstance(hashes, dict):
            return None
        for mid in row.get("membership") or []:
            value = hashes.get(mid)
            if not isinstance(value, str) or not value:
                return None
            if mid in recorded and recorded[mid] != value:
                return None
            recorded[mid] = value
    return recorded


def package_state(ledger_dir: Path, derived_root: str | Path | None,
                  snapshot) -> tuple[dict | None, str, str | None]:
    """Return ``(package, fresh|stale|missing|corrupt, reason)``.

    A baseline remains fresh when later events leave all rendered members
    unchanged. New recallable nodes become the hot view; journal, evidence,
    edges and receipts do not force an otherwise pointless Dream rerun.
    """
    directory = packages_dir(ledger_dir, derived_root)
    current = directory / "current.json"
    if not current.is_file():
        return None, "missing", "no current.json — run `engram dream`"
    try:
        pointer = json.loads(current.read_text(encoding="utf-8"))
    except (ValueError, OSError) as exc:
        return None, "corrupt", f"current.json unreadable: {exc}"
    name = pointer.get("package") if isinstance(pointer, dict) else None
    if not isinstance(name, str) or not re.fullmatch(
            r"baseline-[0-9a-f]{12}\.json", name):
        return None, "corrupt", "current.json has an invalid package pointer"
    pkg_path = directory / name
    if not pkg_path.is_file():
        return None, "missing", f"pointed package {name!r} not found"
    try:
        pkg = json.loads(pkg_path.read_text(encoding="utf-8"))
    except ValueError:
        return None, "corrupt", f"{name} is not valid JSON"
    if not isinstance(pkg, dict):
        return None, "corrupt", f"{name} is not a JSON object"
    if not isinstance(pkg.get("rows"), list):
        return None, "corrupt", f"{name} has no rows array"
    body = {k: v for k, v in pkg.items()
            if k not in ("id", "content_digest")}
    digest = content_sha256(body)
    if pkg.get("content_digest") != digest or \
            pkg.get("id") != f"baseline-{digest[7:19]}" or \
            name != f"{pkg.get('id')}.json":
        return None, "corrupt", f"{name} content digest mismatch"

    if pkg.get("schema_version") == PACKAGE_SCHEMA_VERSION:
        semantic_digest = pkg.get("semantic_input_digest")
        algorithm = pkg.get("semantic_algorithm")
        if not isinstance(semantic_digest, str) or \
                not isinstance(algorithm, dict):
            return pkg, "corrupt", (
                "schema 3 package lacks semantic input identity")
        recorded = _package_semantic_member_states(pkg)
        if recorded is None:
            return pkg, "corrupt", (
                "schema 3 package lacks strict semantic member bindings")
        current_digest = semantic_input.semantic_input_digest(
            snapshot.conn, algorithm)
        current_states = semantic_input.member_bindings(snapshot.conn)
        changed = sorted(mid for mid, value in recorded.items()
                         if current_states.get(mid) != value)
        if changed:
            sample = ", ".join(changed[:3])
            return pkg, "stale", (
                f"{len(changed)} baseline member(s) changed, retired, or"
                f" changed evidence/relationships ({sample}) — re-run dream")
        hot_count = len(set(current_states) - set(recorded))
        if hot_count:
            return pkg, "fresh", (
                f"semantic input has {hot_count} newer memory node(s) in"
                " hot view")
        if current_digest != semantic_digest:
            return pkg, "fresh", (
                "only semantic state outside rendered members changed;"
                " baseline remains fresh")
        return pkg, "fresh", (
            "semantic input unchanged; only non-rendered ledger state changed")

    try:
        package_events = int(pkg.get("event_count", -1))
    except (TypeError, ValueError):
        return None, "corrupt", f"{name} has invalid event_count"

    exact_watermark = (
        pkg.get("ledger_fingerprint") == snapshot.fingerprint
        and package_events == snapshot.event_count
        and pkg.get("projection_state_hash") == snapshot.state_hash
    )
    if exact_watermark:
        return pkg, "fresh", None

    recorded = _package_member_states(pkg)
    if recorded is None:
        return pkg, "stale", (
            "legacy package lacks member-state hashes — re-run dream")
    current_states = _current_member_states(snapshot)
    changed = sorted(mid for mid, member_digest in recorded.items()
                     if current_states.get(mid) != member_digest)
    if changed:
        sample = ", ".join(changed[:3])
        return pkg, "stale", (
            f"{len(changed)} baseline member(s) changed or retired"
            f" ({sample}) — re-run dream")
    hot_count = len(set(current_states) - set(recorded))
    if hot_count:
        return pkg, "fresh", (
            f"baseline watermark {pkg.get('event_count')};"
            f" {hot_count} newer memory node(s) are in hot view")
    return pkg, "fresh", (
        f"baseline watermark {pkg.get('event_count')}; only non-rendered"
        " ledger state changed")


def hot_view(pkg: dict, snapshot) -> list[dict]:
    """Current nodes not absorbed, plus changed members for old packages."""
    if pkg.get("schema_version") == PACKAGE_SCHEMA_VERSION:
        return semantic_input.hot_view(snapshot.conn, pkg.get("rows") or [])
    recorded: dict[str, str] = {}
    for row in pkg.get("rows", []):
        if not isinstance(row, dict):
            continue
        hashes = row.get("membership_hashes") or {}
        for mid in row.get("membership") or []:
            if mid in hashes:
                recorded[mid] = hashes[mid]
            else:
                recorded.setdefault(mid, "")
    hot = []
    for mid, text, status, scope, memory_type in snapshot.conn.execute(
            "SELECT memory_id, text, status, scope, type FROM memory_nodes"
            " WHERE status IN ('active','disputed') ORDER BY memory_id"):
        if mid not in recorded:
            hot.append({"id": mid, "text": text, "status": status,
                        "scope": scope, "type": memory_type})
        elif recorded[mid] and recorded[mid] != content_hash(text):
            hot.append({"id": mid, "text": text, "status": status,
                        "scope": scope, "type": memory_type,
                        "changed": True})
    return hot
