"""Asset providers + object-first synchronization (P4,
PLAN-file-image-memory §11).

Provider contract (§11): put / has / get / verify / delete, where
``delete`` demands explicit authorization (P5 wires the purge receipt).
Providers are CONTENT-ADDRESSED: the key IS the digest, so the same
bytes land on the same key from any device (idempotent by construction)
and different bytes can never share a key.

Shipped providers:
- ``LocalProvider`` — the machine's own object store (the default
  ``local`` provider; single-machine use needs nothing else);
- ``FilesystemProvider`` — a user-designated directory as the "remote"
  (typically an encrypted sync folder). Each object is stored under
  ``sha256/<2>/<62>`` with a sidecar metadata JSON; every transfer
  re-hashes the bytes and refuses any digest mismatch, so a lying or
  corrupted remote can never enter the local store.

Object-first rule (§11): objects upload and VERIFY before the ledger
events referencing them sync (git). ``pending_push`` reports exactly the
digests a device must push before its ``git push``: registered in the
ledger, present locally, absent remotely. The receiving side tolerates
``remote-only`` (ledger arrived, object not yet) and materializes it
on demand via ``fetch_missing``.

Client-side encryption (§16-1 adopted: OFF by default, interface
ready): ``Encryptor`` is the seam; ``NoEncryption`` is the default and
a real cipher (external key reference) slots in without touching the
transfer, verification, or metadata protocol.

Resumption honesty: transfers are per-object restartable (temp file +
atomic rename; a crash leaves a dotfile that the next pass ignores and
replaces), not byte-range resumable — fine for the filesystem provider;
a future S3 provider can layer multipart on the same contract.
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from pathlib import Path

from .. import paths as paths_mod
from .. import replay as replay_mod

_READ_CHUNK = 1 << 20


class _DiscardSink:
    """Stream sink used to verify decrypted plaintext without buffering it."""

    @staticmethod
    def write(blob: bytes) -> int:
        return len(blob)


# ----------------------------------------------------------- encryption

class NoEncryption:
    """Default (§16-1): identity transform. A real encryptor implements
    the same two methods over streams and brings its OWN external key
    reference — keys never live in config, the ledger, or git."""
    scheme = "none"

    def wrap(self, source: Path, sink) -> tuple[str, int]:
        """Stream source → sink; return (plaintext_digest, bytes)."""
        h = hashlib.sha256()
        size = 0
        with source.open("rb") as fh:
            while True:
                chunk = fh.read(_READ_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                size += len(chunk)
                sink.write(chunk)
        return "sha256:" + h.hexdigest(), size

    def unwrap(self, source: Path, sink) -> tuple[str, int]:
        h = hashlib.sha256()
        size = 0
        with source.open("rb") as fh:
            while True:
                chunk = fh.read(_READ_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                size += len(chunk)
                sink.write(chunk)
        return "sha256:" + h.hexdigest(), size


# ------------------------------------------------------------- provider

class LocalProvider:
    """The machine's own object store viewed as a provider: put/get are
    file moves, verify re-hashes. Single-machine usage stops here."""
    name = "local"

    def __init__(self, ledger_dir: Path):
        self.ledger_dir = Path(ledger_dir)
        self.encryptor = NoEncryption()

    def _path(self, digest: str) -> Path:
        return paths_mod.object_path(self.ledger_dir, digest)

    def has(self, digest: str) -> bool:
        return self._path(digest).is_file()

    def put(self, digest: str, source: Path) -> dict:
        source = Path(source)
        h = hashlib.sha256()
        size = 0
        with source.open("rb") as fh:
            while True:
                chunk = fh.read(_READ_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                size += len(chunk)
        actual = "sha256:" + h.hexdigest()
        if actual != digest:
            raise ValueError(f"put refused: source hashes to {actual},"
                             f" not {digest}")
        dst = self._path(digest)
        dst.parent.mkdir(parents=True, exist_ok=True)
        if dst.exists():
            return {"digest": digest, "uploaded": False}
        paths_mod.atomic_replace(source, dst)
        return {"digest": digest, "uploaded": True, "byte_size": size}

    def get(self, digest: str) -> Path:
        path = self._path(digest)
        if not path.is_file():
            raise ValueError(f"{digest}: missing-local")
        return path

    def verify(self, digest: str) -> bool:
        path = self._path(digest)
        if not path.is_file():
            return False
        h = hashlib.sha256()
        with path.open("rb") as fh:
            for chunk in iter(lambda: fh.read(_READ_CHUNK), b""):
                h.update(chunk)
        return "sha256:" + h.hexdigest() == digest

    def delete(self, digest: str, authorization: str) -> dict:
        if not authorization or not authorization.strip():
            raise ValueError("delete requires explicit authorization"
                             " (P5 purge receipts supply it)")
        path = self._path(digest)
        if path.exists():
            path.unlink()
        return {"digest": digest, "deleted": True}


class FilesystemProvider:
    """A designated directory as the remote object store (§11 provider
    2: the user's encrypted sync folder). Layout mirrors the local store
    plus a per-object sidecar ``meta/<hex>.json`` recording the transfer
    (never secret material)."""
    name = "filesystem"

    def __init__(self, root: str | Path, encryptor=None):
        self.root = Path(root).resolve()
        self.encryptor = encryptor or NoEncryption()

    def _object(self, digest: str) -> Path:
        digest = paths_mod.normalize_asset_digest(digest)
        hexpart = digest.split(":", 1)[1]
        return self.root / "sha256" / hexpart[:2] / hexpart

    def _meta(self, digest: str) -> Path:
        digest = paths_mod.normalize_asset_digest(digest)
        return self.root / "meta" / (digest.split(":", 1)[1] + ".json")

    def has(self, digest: str) -> bool:
        return self._object(digest).is_file()

    def put(self, digest: str, source: Path) -> dict:
        source = Path(source)
        dst = self._object(digest)
        if dst.is_file() and self.verify(digest):
            return {"digest": digest, "uploaded": False}
        dst.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".put-", dir=dst.parent)
        tmp = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as sink:
                actual, size = self.encryptor.wrap(source, sink)
                sink.flush()
                os.fsync(sink.fileno())
            if actual != digest:
                raise ValueError(
                    f"put refused: source hashes to {actual}, not"
                    f" {digest} — nothing was uploaded")
            paths_mod.atomic_replace(tmp, dst)
        finally:
            tmp.unlink(missing_ok=True)
        meta = {"digest": digest, "byte_size": size,
                "encryption": self.encryptor.scheme,
                "put_at": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                        time.gmtime())}
        meta_path = self._meta(digest)
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        paths_mod.atomic_write_text(
            meta_path, json.dumps(meta, sort_keys=True, indent=1))
        return {"digest": digest, "uploaded": True, "byte_size": size}

    def get(self, digest: str, *, ledger_dir: Path) -> Path:
        """Fetch a remote object into the LOCAL store, re-verifying the
        digest during the transfer — a tampered or lying remote is
        refused and the local store stays clean."""
        remote = self._object(digest)
        if not remote.is_file():
            raise ValueError(f"{digest}: not present on remote")
        local = paths_mod.object_path(ledger_dir, digest)
        if local.is_file():
            return local
        qdir = paths_mod.quarantine_dir(ledger_dir)
        qdir.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix="fetch-", dir=qdir)
        tmp = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as sink:
                actual, _size = self.encryptor.unwrap(remote, sink)
                sink.flush()
                os.fsync(sink.fileno())
            if actual != digest:
                raise ValueError(
                    f"fetch refused: remote bytes for {digest} hash to"
                    f" {actual} — tampered or corrupted remote")
            local.parent.mkdir(parents=True, exist_ok=True)
            paths_mod.atomic_replace(tmp, local)
        finally:
            tmp.unlink(missing_ok=True)
        return local

    def verify(self, digest: str) -> bool:
        remote = self._object(digest)
        if not remote.is_file():
            return False
        try:
            actual, _size = self.encryptor.unwrap(remote, _DiscardSink())
        except (OSError, ValueError):
            return False
        return actual == digest

    def delete(self, digest: str, authorization: str) -> dict:
        if not authorization or not authorization.strip():
            raise ValueError("delete requires explicit authorization"
                             " (P5 purge receipts supply it)")
        removed = []
        for path in (self._object(digest), self._meta(digest)):
            if path.exists():
                path.unlink()
                removed.append(path.name)
        return {"digest": digest, "deleted": bool(removed)}


# ---------------------------------------------------------- sync logic

def _registered(ledger_dir: Path) -> dict[str, dict]:
    conn, _meta = replay_mod.replay(ledger_dir)
    try:
        rows = conn.execute(
            "SELECT digest, payload_json FROM memory_assets").fetchall()
    finally:
        conn.close()
    out = {}
    for digest, payload_json in rows:
        try:
            digest = paths_mod.normalize_asset_digest(digest,
                                                      allow_bare=False)
        except (TypeError, ValueError):
            continue                 # legacy external refs are not objects
        out[digest] = json.loads(payload_json)
    return out


def sync_status(ledger_dir: Path, provider) -> dict:
    """Honest per-digest state over registered assets: both / local-only
    / remote-only / missing-everywhere (§9: availability becomes an
    explicit state, never a guess)."""
    registered = _registered(ledger_dir)
    local = LocalProvider(ledger_dir)
    both, local_only, remote_only, missing = [], [], [], []
    for digest in sorted(registered):
        here, there = local.has(digest), provider.has(digest)
        if here and there:
            both.append(digest)
        elif here:
            local_only.append(digest)
        elif there:
            remote_only.append(digest)
        else:
            missing.append(digest)
    return {"both": both, "local_only": local_only,
            "remote_only": remote_only, "missing_everywhere": missing,
            "counts": {"both": len(both), "local_only": len(local_only),
                       "remote_only": len(remote_only),
                       "missing_everywhere": len(missing)}}


def pending_push(ledger_dir: Path, provider) -> list[str]:
    """The object-first gate (§11): digests that MUST be uploaded and
    verified before the ledger chunks referencing them leave this
    machine (git push). Orphan objects are deliberately absent — only
    ledger-registered assets gate the sync."""
    local = LocalProvider(ledger_dir)
    pending = []
    for digest in sorted(_registered(ledger_dir)):
        if not local.has(digest):
            continue
        try:
            verified = provider.has(digest) and provider.verify(digest)
        except (OSError, ValueError):
            verified = False
        if not verified:
            pending.append(digest)
    return pending


def push_objects(ledger_dir: Path, provider, *, digests=None) -> dict:
    """Make the remote COMPLETE over registered assets: upload every
    digest the remote lacks, skip ones already there (same digest, same
    key — multi-device uploads converge), refuse nothing silently.
    Idempotent by construction; ``pending_push`` is the tighter
    object-first GATE report used before a git push of ledger chunks."""
    local = LocalProvider(ledger_dir)
    targets = digests if digests is not None else \
        sorted(_registered(ledger_dir))
    pushed, skipped, failed = [], [], []
    for digest in targets:
        try:
            if provider.has(digest) and provider.verify(digest):
                skipped.append(digest)
                continue
            if not local.has(digest):
                raise ValueError(f"{digest}: missing-local and absent"
                                 " on remote — nothing to push")
            report = provider.put(digest, local.get(digest))
            if not provider.verify(digest):
                raise ValueError(
                    f"{digest}: provider did not verify after upload")
            (pushed if report.get("uploaded") else skipped).append(digest)
        except (OSError, ValueError) as exc:
            failed.append({"digest": digest, "error": str(exc)})
    return {"pushed": pushed, "skipped_existing": skipped,
            "failed": failed}


def fetch_missing(ledger_dir: Path, provider, *, digests=None) -> dict:
    """Materialize remote-only assets locally (§11 on-demand fetch):
    each transfer re-verifies the digest; refusals leave the local
    store untouched."""
    if digests is None:
        digests = sync_status(ledger_dir, provider)["remote_only"]
    fetched, failed = [], []
    for digest in digests:
        try:
            provider.get(digest, ledger_dir=ledger_dir)
            fetched.append(digest)
        except (OSError, ValueError) as exc:
            failed.append({"digest": digest, "error": str(exc)})
    return {"fetched": fetched, "failed": failed}


def verify_remote(provider, *, digests=None) -> dict:
    """Re-hash remote objects (§10: provider claims are never trusted —
    bytes are re-verified by digest)."""
    ok, bad, absent = [], [], []
    for digest in digests or []:
        if not provider.has(digest):
            absent.append(digest)
        elif provider.verify(digest):
            ok.append(digest)
        else:
            bad.append(digest)
    return {"ok": ok, "mismatch": bad, "absent": absent}
