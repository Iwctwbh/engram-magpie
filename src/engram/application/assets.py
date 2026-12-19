"""Local content-addressed object store + asset import (P1,
PLAN-file-image-memory §5/§7/§9).

Physical layout (paths.py owns the resolution):

    <memory-root>/assets/objects/sha256/ab/abcdef...   final objects
    <memory-root>/assets/quarantine/import-*.tmp      unverified in-flight

Import transaction (§7, D5 — object first, ledger second):

    stream-hash into quarantine (same volume as objects)
      → fsync → re-read and re-verify digest/size
      → atomic replace into objects/sha256/<2>/<62>
      → ONE atomic ledger batch (register [+ memory + attach])

Failure semantics: an object write failure never touches the ledger; a
ledger failure after a successful object write leaves an UNREFERENCED
ORPHAN — reported by ``orphans_report`` but never auto-deleted; the same
digest imported twice reuses the object (dedupe) and appends no second
register event; a file that changes during the read is rejected outright.

Capacity (§15.3): single-file caps (100 MB default, 2 GB explicit
override ceiling), an optional total-originals quota that STOPS imports
when reached (never evicts), and a free-disk margin check before the
copy begins.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

from .. import ledger as ledger_mod
from .. import paths as paths_mod
from .. import replay as replay_mod
from ..domain.events import (
    RETENTION_POLICIES,
    SENSITIVITY_LEVELS,
    make_event_id,
)

_READ_CHUNK = 1 << 20          # 1 MiB streaming window
_SNIFF_WINDOW = 64 * 1024      # enough head bytes for every magic
DEFAULT_MIME_ALLOWLIST = ("image/png", "image/jpeg", "image/webp",
                          "application/pdf", "text/plain")


@dataclass
class AssetPolicy:
    """Import policy (§15.2/§15.3). All values configurable; the defaults
    are the §16 adopted recommendations."""
    max_copy_bytes: int = 100 * 1024 * 1024
    max_override_bytes: int = 2 * 1024 ** 3
    mime_allowlist: tuple[str, ...] = DEFAULT_MIME_ALLOWLIST
    total_quota_bytes: int | None = None
    disk_margin_bytes: int = 64 * 1024 * 1024


@dataclass
class ImportReport:
    digest: str
    byte_size: int
    media_type: str
    object_path: str
    deduplicated: bool
    registered: bool          # False when the digest was already known
    event_ids: list[str] = field(default_factory=list)


# ------------------------------------------------------------- sniffing

def sniff_media_type(head: bytes) -> str | None:
    """Content sniffing (§6.1): magic bytes first, extension never
    consulted. Returns None for anything unrecognized."""
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if len(head) >= 12 and head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    if head.startswith(b"%PDF-"):
        return "application/pdf"
    if b"\x00" not in head:
        try:
            head.decode("utf-8")
            return "text/plain"
        except UnicodeDecodeError:
            pass
    return None


def _hash_file(path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(_READ_CHUNK)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return "sha256:" + h.hexdigest(), size


def _tree_bytes(root: Path) -> int:
    total = 0
    if not root.is_dir():
        return 0
    for p in root.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except OSError:
                pass
    return total


# --------------------------------------------------------------- import

def import_file(ledger_dir: Path, src_path: str | Path, *,
                policy: AssetPolicy | None = None,
                sensitivity: str | None = None,
                retention: str | None = None,
                caption: str | None = None, meaning: str | None = None,
                source_name: str | None = None,
                memory_text: str | None = None,
                memory_type: str = "fact", role: str = "evidence",
                override_size: bool = False, actor: str = "operator",
                ) -> ImportReport:
    """Copy a file into the object store and register it (optionally with
    a memory + attach in the same atomic batch). Raises ValueError/OSError
    on any policy or integrity violation — with the ledger untouched."""
    ledger_dir = Path(ledger_dir)
    src = Path(src_path)
    policy = policy or AssetPolicy()
    if sensitivity is not None and sensitivity not in SENSITIVITY_LEVELS:
        raise ValueError(f"unknown sensitivity {sensitivity!r}")
    if retention is not None and retention not in RETENTION_POLICIES:
        raise ValueError(f"unknown retention {retention!r}")

    stat0 = src.stat()
    size = stat0.st_size
    if size <= 0:
        raise ValueError(f"{src}: empty files are not importable")
    cap = policy.max_override_bytes if override_size \
        else policy.max_copy_bytes
    if size > cap:
        raise ValueError(
            f"{src}: {size} bytes exceeds the "
            f"{'override ' if override_size else ''}cap of {cap} bytes"
            " — register an external reference instead (PLAN §7)")

    objects = paths_mod.objects_dir(ledger_dir)
    # the memory root always exists (it contains the ledger dir)
    free = shutil.disk_usage(
        objects if objects.exists()
        else Path(ledger_dir).resolve().parent).free
    if free < size + policy.disk_margin_bytes:
        raise ValueError(
            f"insufficient disk space: {free} free, need"
            f" {size + policy.disk_margin_bytes} (object + safety margin)")
    if policy.total_quota_bytes is not None and \
            _tree_bytes(objects) + size > policy.total_quota_bytes:
        raise ValueError(
            "total originals quota reached — import stopped; existing"
            " originals are never auto-evicted (PLAN §15.3)")

    digest, media_type, registered_before, object_existed = \
        _quarantine_and_verify(ledger_dir, src, policy)

    # None means "not specified": new assets receive the defaults, while
    # re-imports preserve the stored classification instead of silently
    # downgrading a restricted object through an ordinary import.
    stored = registered_before or {}
    sensitivity = (sensitivity if sensitivity is not None else
                   stored.get("sensitivity", "private"))
    retention = (retention if retention is not None else
                 stored.get("retention", "keep"))

    # ledger events: register (+ optional memory + attach), one batch
    events: list[dict] = []
    register = {
        "id": make_event_id("asset_register"), "parents": None,
        "kind": "asset_register", "ts": ledger_mod.utc_now_iso(),
        "actor": actor,
        "payload": {
            "schema_version": "asset/2", "digest": digest,
            "ref": "asset:" + digest, "media_type": media_type,
            "byte_size": size, "created_at": ledger_mod.utc_now_iso(),
            "sensitivity": sensitivity, "retention": retention,
        },
    }
    if source_name:
        # §5: the original filename is recorded ONLY when explicitly
        # offered (privacy default: no filenames in the ledger)
        register["payload"]["source_name"] = source_name
    if caption:
        register["payload"]["caption"] = caption
    if meaning:
        register["payload"]["meaning"] = meaning

    if not registered_before:
        events.append(register)
    else:
        # Re-registration is normally skipped (dedupe), EXCEPT when the
        # caller moved a POLICY field: a sensitivity/retention change is
        # a deliberate act and must not be silently dropped. The
        # reducer merges subjective fields deterministic last-wins.
        if any(register["payload"].get(field) != stored.get(field)
               for field in ("sensitivity", "retention")
               if register["payload"].get(field) is not None):
            events.append(register)

    if memory_text:
        memory_id = "m-file-" + hashlib.sha256(
            (digest + "\x1f" + memory_text).encode("utf-8")).hexdigest()[:12]
        events.append({
            "id": make_event_id("memory_upsert"), "parents": None,
            "kind": "memory_upsert", "ts": ledger_mod.utc_now_iso(),
            "actor": actor,
            "payload": {"memory_id": memory_id, "type": memory_type,
                        "text": memory_text, "source": "import"},
        })
        events.append({
            "id": make_event_id("asset_attach"), "parents": None,
            "kind": "asset_attach", "ts": ledger_mod.utc_now_iso(),
            "actor": actor,
            "payload": {"memory_id": memory_id, "digest": digest,
                        "role": role, "ordinal": 0},
        })
    if events:
        ledger_mod.append_events(ledger_dir, events, atomic_batch=True)
    return ImportReport(
        digest=digest, byte_size=size, media_type=media_type,
        object_path=str(paths_mod.object_path(ledger_dir, digest)),
        deduplicated=object_existed,
        registered=not registered_before,
        event_ids=[e["id"] for e in events])


def _quarantine_and_verify(ledger_dir: Path, src: Path,
                           policy: AssetPolicy
                           ) -> tuple[str, str, bool, bool]:
    """Stream src into quarantine with a running hash, fsync, re-read and
    verify, then atomically publish into the object tree. Returns
    ``(digest, media_type, already_registered, object_existed)``."""
    stat0 = src.stat()
    qdir = paths_mod.quarantine_dir(ledger_dir)
    qdir.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix="import-", suffix=".tmp", dir=qdir)
    tmp = Path(tmp_name)
    h = hashlib.sha256()
    head = b""
    try:
        with os.fdopen(fd, "wb") as out, src.open("rb") as inp:
            while True:
                chunk = inp.read(_READ_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                if len(head) < _SNIFF_WINDOW:
                    head += chunk[:_SNIFF_WINDOW - len(head)]
                out.write(chunk)
            out.flush()
            os.fsync(out.fileno())
        digest = "sha256:" + h.hexdigest()

        # the source must not have moved under us (§7: reject + retry)
        stat1 = src.stat()
        if (stat1.st_size, stat1.st_mtime_ns) != \
                (stat0.st_size, stat0.st_mtime_ns):
            raise ValueError(f"{src}: changed during import — retry")

        # torn-write / bit-rot detection before the object becomes final
        reread_digest, reread_size = _hash_file(tmp)
        if reread_digest != digest or reread_size != stat0.st_size:
            raise ValueError(
                f"{src}: quarantine re-read mismatch ({reread_digest}"
                f" / {reread_size}) — object not published")

        media_type = sniff_media_type(head)
        if media_type is None or media_type not in policy.mime_allowlist:
            raise ValueError(
                f"{src}: media type {media_type!r} is outside the"
                f" allowlist {list(policy.mime_allowlist)}")

        dst = paths_mod.object_path(ledger_dir, digest)
        object_existed = dst.exists()
        if object_existed:
            stored_digest, stored_size = _hash_file(dst)
            if stored_digest != digest or stored_size != stat0.st_size:
                raise ValueError(
                    f"object for {digest} failed full integrity verification"
                    f" ({stored_digest} / {stored_size}) — refusing to"
                    " treat corrupted bytes as a deduplicated object")
            # dedupe: the bytes are already authoritative on disk
            tmp.unlink()
        else:
            dst.parent.mkdir(parents=True, exist_ok=True)
            paths_mod.atomic_replace(tmp, dst)

        registered = _registered_payload(ledger_dir, digest)
        return digest, media_type, registered, object_existed
    finally:
        tmp.unlink(missing_ok=True)


def _registered_payload(ledger_dir: Path, digest: str) -> dict | None:
    """Stored payload for a digest, or None when unregistered."""
    conn, _meta = replay_mod.replay(ledger_dir)
    try:
        row = conn.execute(
            "SELECT payload_json FROM memory_assets WHERE digest=?",
            (digest,)).fetchone()
        return json.loads(row[0]) if row is not None else None
    finally:
        conn.close()


# ---------------------------------------------------------- inspection

def asset_row(ledger_dir: Path, digest: str) -> dict | None:
    conn, _meta = replay_mod.replay(ledger_dir)
    try:
        row = conn.execute(
            "SELECT digest, ref, media_type, caption, meaning, created_at,"
            " payload_json FROM memory_assets WHERE digest=?",
            (digest,)).fetchone()
        if row is None:
            return None
        return {"digest": row[0], "ref": row[1], "media_type": row[2],
                "caption": row[3], "meaning": row[4], "created_at": row[5],
                "payload": json.loads(row[6])}
    finally:
        conn.close()


def _managed_object_path(ledger_dir: Path, digest: str) -> Path | None:
    """Return a v2 managed-object path; legacy external refs have none."""
    try:
        return paths_mod.object_path(ledger_dir, digest)
    except (TypeError, ValueError):
        return None


def show_asset(ledger_dir: Path, digest: str) -> dict:
    row = asset_row(ledger_dir, digest)
    path = _managed_object_path(ledger_dir, digest)
    availability = _availability(path, row)
    if row is None:
        return {"digest": digest, "registered": False,
                "local_object": bool(path and path.exists()),
                "availability": availability,
                "links": []}
    conn, _meta = replay_mod.replay(ledger_dir)
    try:
        links = [{"memory_id": r[0], "role": r[1], "ordinal": r[2],
                  "caption": r[3]}
                 for r in conn.execute(
                     "SELECT memory_id, role, ordinal, caption"
                     " FROM memory_asset_links WHERE digest=?"
                     " ORDER BY memory_id, role", (digest,))]
    finally:
        conn.close()
    return {**row, "registered": True,
            "local_object": bool(path and path.exists()),
            "availability": availability, "links": links,
            "object_path": str(path) if path is not None else None}


def _availability(path: Path | None, row: dict | None) -> str:
    if path is None:
        return "external-reference" if row is not None else "invalid-digest"
    if not path.exists():
        return "missing-local"
    if row is not None:
        expected = row.get("payload", {}).get("byte_size")
        if expected is not None and path.stat().st_size != expected:
            return "size-mismatch"
    return "present"


def availability_of(ledger_dir: Path, digest: str) -> str:
    """Machine-local object state for one registered digest: present /
    size-mismatch / missing-local (remote-only arrives with P4)."""
    return _availability(_managed_object_path(ledger_dir, digest),
                         asset_row(ledger_dir, digest))


def assets_for_memory(ledger_dir: Path, memory_id: str) -> list[dict]:
    """memory -> asset cards (P2 双向查询): metadata plus LOCAL
    availability. Bytes are never loaded (§9). Restricted assets keep
    their card (digest/role/type) but drop caption/meaning text — the
    r3 visibility contract applies to default recall output."""
    from ..query.context import detail_payload

    conn, _meta = replay_mod.replay(ledger_dir)
    try:
        payload = detail_payload(conn, memory_id, assets=True)
    finally:
        conn.close()
    if payload is None:
        return []
    cards = payload.get("assets") or []
    out = []
    for card in cards:
        enriched = dict(card)
        digest = card["digest"]
        row = asset_row(ledger_dir, digest)
        enriched["availability"] = _availability(
            paths_mod.object_path(ledger_dir, digest), row)
        if card.get("sensitivity") == "restricted":
            enriched.pop("caption", None)
            enriched.pop("meaning", None)
            enriched.pop("link_caption", None)
        out.append(enriched)
    return out


def attach_candidates(digest: str, byte_size: int, media_type: str,
                      memory_id: str, memory_text: str, *,
                      memory_type: str = "fact", role: str = "evidence",
                      sensitivity: str = "private",
                      retention: str = "keep",
                      caption: str | None = None
                      ) -> list[dict]:
    """Candidate-form atomic unit for the AI/caller path (P2, §6.3):
    [asset_register, memory_upsert, asset_attach] — submit through
    ``candidates.submit`` so ONE atomic batch carries the whole unit and
    retries are idempotent. The object itself must already be in the
    store (the candidate path never moves bytes)."""
    register_payload = {
        "schema_version": "asset/2", "digest": digest,
        "ref": "asset:" + digest, "media_type": media_type,
        "byte_size": byte_size, "sensitivity": sensitivity,
        "retention": retention,
    }
    if caption:
        register_payload["caption"] = caption
    return [
        {"kind": "asset_register", "payload": register_payload},
        {"kind": "memory_upsert", "payload": {
            "memory_id": memory_id, "type": memory_type,
            "text": memory_text, "source": "import"}},
        {"kind": "asset_attach", "payload": {
            "memory_id": memory_id, "digest": digest, "role": role,
            "ordinal": 0}},
    ]


def verify_assets(ledger_dir: Path, *, digest: str | None = None,
                  full: bool = False) -> dict:
    """Metadata-only by default (§15.4: byte re-hash is the explicit slow
    path). ``full`` re-hashes every checked object."""
    conn, _meta = replay_mod.replay(ledger_dir)
    try:
        if digest is None:
            rows = conn.execute(
                "SELECT digest, payload_json FROM memory_assets"
                " ORDER BY digest").fetchall()
        else:
            rows = conn.execute(
                "SELECT digest, payload_json FROM memory_assets"
                " WHERE digest=?", (digest,)).fetchall()
    finally:
        conn.close()

    results = []
    ok = True
    for digest_str, payload_json in rows:
        payload = json.loads(payload_json)
        path = _managed_object_path(ledger_dir, digest_str)
        entry = {"digest": digest_str}
        if path is None:
            entry["status"] = "external-reference"
        elif not path.exists():
            entry["status"] = "missing-local"
            ok = False
        elif payload.get("byte_size") is not None \
                and path.stat().st_size != payload["byte_size"]:
            entry["status"] = "size-mismatch"
            ok = False
        elif full:
            actual, _size = _hash_file(path)
            if actual != digest_str:
                entry["status"] = "digest-mismatch"
                ok = False
            else:
                entry["status"] = "ok"
        else:
            entry["status"] = "ok"
        results.append(entry)
    return {"ok": ok, "checked": len(results), "results": results}


def export_asset(ledger_dir: Path, digest: str, output: Path, *,
                 include_restricted: bool = False) -> dict:
    """Explicit export (§9): stream the object out, re-verifying the
    digest during the copy, and land it atomically at ``output``."""
    row = asset_row(ledger_dir, digest)
    if row is not None and \
            row.get("payload", {}).get("sensitivity") == "restricted" \
            and not include_restricted:
        raise ValueError(
            "restricted asset: export requires explicit --include-restricted"
            " (r3 visibility contract)")
    src = paths_mod.object_path(ledger_dir, digest)
    if not src.exists():
        raise ValueError(f"{digest}: missing-local — nothing to export")
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".export-", dir=output.parent)
    tmp = Path(tmp_name)
    h = hashlib.sha256()
    size = 0
    try:
        with os.fdopen(fd, "wb") as out, src.open("rb") as inp:
            while True:
                chunk = inp.read(_READ_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                size += len(chunk)
                out.write(chunk)
            out.flush()
            os.fsync(out.fileno())
        actual = "sha256:" + h.hexdigest()
        if actual != digest:
            raise ValueError(
                f"export aborted: object bytes hash to {actual}, not"
                f" {digest} — the store is corrupted, not the export")
        paths_mod.atomic_replace(tmp, output)
    finally:
        tmp.unlink(missing_ok=True)
    return {"digest": digest, "output": str(output), "byte_size": size}


def orphans_report(ledger_dir: Path, *,
                   quarantine_max_age_s: float = 86400.0) -> dict:
    """GC CANDIDATES only (§12): unreferenced objects and stale quarantine
    files. Nothing is deleted — actual removal is an explicit operator
    decision, because a concurrent sync or an old device may still be
    about to reference the object from its ledger."""
    conn, _meta = replay_mod.replay(ledger_dir)
    try:
        registered = {r[0] for r in conn.execute(
            "SELECT digest FROM memory_assets")}
    finally:
        conn.close()

    unreferenced = []
    objects = paths_mod.objects_dir(ledger_dir)
    # objects live at objects/sha256/<first-2>/<remaining-62>
    if (objects / "sha256").is_dir():
        for p in (objects / "sha256").glob("*/*"):
            if not p.is_file():
                continue
            digest = "sha256:" + p.name
            if digest not in registered:
                unreferenced.append(
                    {"digest": digest, "byte_size": p.stat().st_size,
                     "path": str(p)})
    stale_quarantine = []
    qdir = paths_mod.quarantine_dir(ledger_dir)
    if qdir.is_dir():
        now = time.time()
        for p in qdir.iterdir():
            if p.is_file() and now - p.stat().st_mtime > quarantine_max_age_s:
                stale_quarantine.append(str(p))
    return {"unreferenced_objects": sorted(
                unreferenced, key=lambda e: e["digest"]),
            "stale_quarantine": sorted(stale_quarantine)}
