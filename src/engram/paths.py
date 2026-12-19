"""Derived-artifact root resolution (PLAN-flow-hardening §2).

The ledger directory is the ONLY synced surface and must contain nothing
but ``*.jsonl``. Every rebuildable artifact — SQLite projection, vector
index, dream packages, rendered views — lives under a derived root that is
physically outside the ledger directory:

    <memory-root>/ledger/*.jsonl        # the only truth, synced
    <memory-root>/.cache/engram/...     # derived, machine-local, rebuildable

Default derived root: ``<ledger-parent>/.cache/engram``. When the ledger
directory is not literally named ``ledger`` (demo copies, scratch ledgers)
a slug is appended so two sibling ledgers never share one cache. An
explicit override (CLI ``--derived-root``) always wins — the skill wrapper
passes its already-resolved ``$cache``.

The append LOCK deliberately does NOT live here: it is derived from the
ledger path alone (see ledger.append_lock) so writers passing different
derived roots still converge on the same lock.
"""
from __future__ import annotations

import os
import tempfile
import time
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path

_CACHE_DIRNAME = ".cache"
_CONFIG_ROOT = Path(__file__).resolve().parents[2]


_job_config = ContextVar("engram_job_config", default=None)


@contextmanager
def job_config(path):
    """Bind nested embedding reads to this worker's ledger without mutating process env."""
    token = _job_config.set(path)
    try:
        yield
    finally:
        _job_config.reset(token)


def machine_path():
    return Path.home() / ".config" / "engram" / "config.json"


def config_path(path=None) -> Path:
    """Resolve a machine settings file, keeping the repository template read-only."""
    local = _CONFIG_ROOT / "config.local.json"
    override = path or _job_config.get() or os.environ.get("ENGRAM_CONFIG_PATH")
    if not override:
        from .machine_config import migrate
        target = machine_path()
        old = target.with_name("config.local.json")
        return migrate(target, old if old.exists() else local)
    target = Path(override)
    # Existing installations may still explicitly supply the old root filename.
    if target.parent.resolve() / target.name == _CONFIG_ROOT / "config.json":
        target = machine_path() if machine_path().exists() else local
    if target.resolve() == (_CONFIG_ROOT / "templates" / "config.json").resolve():
        raise ValueError("The repository templates/config.json is a read-only template. "
                         "Use config.local.json for machine settings.")
    return target


def _lock_byte(fd: int) -> None:
    if os.name == "nt":
        import msvcrt
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
    else:
        import fcntl
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock_byte(fd: int) -> None:
    if os.name == "nt":
        import msvcrt
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    else:
        import fcntl
        fcntl.flock(fd, fcntl.LOCK_UN)


@contextmanager
def byte_lock(path: str | Path, timeout: float = 10.0, *, busy: str = "lock"):
    """Advisory cross-process lock over one byte of a lock file.

    The single primitive behind both the ledger append lock and the
    Dream/DeepDream task lock, so the two can never drift in semantics:
    bounded busy-wait timeout (a wedged holder raises TimeoutError
    instead of hanging CI), unlock-in-finally, and the lock file itself
    is never deleted (unlink+recreate would break mutual exclusion).
    OS ownership makes the lock self-releasing: a crashed holder frees
    it without any cleanup protocol."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fh = path.open("a+b")
    acquired = False
    deadline = time.monotonic() + timeout
    try:
        while True:
            fh.seek(0)
            try:
                _lock_byte(fh.fileno())
                acquired = True
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"{busy} lock timeout ({timeout:.0f}s) on {path}"
                        " — another holder is active")
                time.sleep(0.05)
        yield
    finally:
        if acquired:
            # unlocking a byte this fd never locked is itself an error on
            # Windows (LK_UNLCK on a free region raises) — never mask the
            # original timeout with it
            try:
                fh.seek(0)
                _unlock_byte(fh.fileno())
            finally:
                fh.close()
        else:
            fh.close()


def atomic_replace(source: str | Path, target: str | Path) -> None:
    """Replace with a bounded Windows sharing-violation retry.

    Unique temporary names prevent writers from clobbering one another, but
    Windows can still reject a replace while another thread/process is in its
    own replace call. POSIX normally succeeds on the first attempt.
    """
    for attempt in range(80):
        try:
            os.replace(source, target)
            return
        except PermissionError:
            if attempt == 79:
                raise
            time.sleep(min(0.002 * (attempt + 1), 0.05))


def derived_root(ledger_dir: str | Path,
                 override: str | Path | None = None) -> Path:
    """Resolve the derived root for a ledger directory."""
    if override is not None:
        return Path(override)
    ledger = Path(ledger_dir).resolve()
    name = ledger.name.strip(".")
    slug = "engram" if ledger.name == "ledger" else f"engram-{name}"
    return ledger.parent / _CACHE_DIRNAME / slug


def vectors_dir(ledger_dir: str | Path,
                override: str | Path | None = None) -> Path:
    return derived_root(ledger_dir, override) / "vectors"


def outbox_root(ledger_dir: str | Path) -> Path:
    """Durable local submissions; never a rebuildable or synced cache."""
    ledger = Path(ledger_dir).resolve()
    slug = "outbox" if ledger.name == "ledger" else f"outbox-{ledger.name}"
    return ledger.parent / slug


def assets_root(ledger_dir: str | Path) -> Path:
    """Persistent content-addressed asset store beside the ledger
    (PLAN-file-image-memory §5). Deliberately NOT below ``.cache``:
    object originals are authoritative bytes, never rebuildable derived
    data, and must survive a derived-root wipe (purge wipes caches).

    Same slugging rule as ``derived_root``: a ledger directory literally
    named ``ledger`` (the standard hub layout) shares the memory root's
    ``assets/``; any other name (scratch copies, demo ledgers) gets a
    namespaced ``assets-<name>`` so sibling ledgers never share one
    object store."""
    ledger = Path(ledger_dir).resolve()
    if ledger.name == "ledger":
        return ledger.parent / "assets"
    slug = ledger.name.strip(".") or "ledger"
    return ledger.parent / f"assets-{slug}"


def objects_dir(ledger_dir: str | Path) -> Path:
    return assets_root(ledger_dir) / "objects"


def quarantine_dir(ledger_dir: str | Path) -> Path:
    """Unverified in-flight imports; nothing here is ledger-referenceable."""
    return assets_root(ledger_dir) / "quarantine"


def normalize_asset_digest(digest: str, *, allow_bare: bool = True) -> str:
    """Validate and normalize one content-addressed asset identifier.

    This is the single gate in front of every digest-to-path conversion.
    Separators and traversal must never reach export, fetch, or purge paths.
    """
    if not isinstance(digest, str):
        raise TypeError("asset digest must be a string")
    if allow_bare and len(digest) == 64 and ":" not in digest:
        digest = "sha256:" + digest
    prefix, sep, hexpart = digest.partition(":")
    if sep != ":" or prefix != "sha256" or len(hexpart) != 64 \
            or any(ch not in "0123456789abcdef" for ch in hexpart):
        raise ValueError("asset digest must be sha256:<64 lowercase hex>")
    return digest


def object_path(ledger_dir: str | Path, digest: str) -> Path:
    """``sha256:<hex>`` → objects/sha256/<first2>/<hex62> (2-level fanout
    keeps one directory well under any filesystem's entry cap)."""
    digest = normalize_asset_digest(digest)
    hexpart = digest.split(":", 1)[1]
    return objects_dir(ledger_dir) / "sha256" / hexpart[:2] / hexpart


def packages_dir(ledger_dir: str | Path,
                 override: str | Path | None = None) -> Path:
    return derived_root(ledger_dir, override) / "packages"


def views_dir(ledger_dir: str | Path,
                 override: str | Path | None = None) -> Path:
    return derived_root(ledger_dir, override) / "views"


def db_path(ledger_dir: str | Path,
            override: str | Path | None = None) -> Path:
    return derived_root(ledger_dir, override) / "memory.db"


def adjudications_dir(ledger_dir: str | Path,
                      override: str | Path | None = None) -> Path:
    """Private root for immutable verified AI adjudication artifacts.

    A caller that explicitly selects a derived root (tests, scratch runs,
    or an isolated workspace) gets an artifact root below that same tree so
    it cannot accidentally write into the user's private memory hub.  Normal
    runs keep the expensive source artifacts beside the private ledger while
    the derived tree stores only the rebuildable lookup index.
    """
    if override is not None:
        # The default Web/CLI override points at the rebuildable cache.  Do
        # not place expensive paid outputs below that tree merely because a
        # caller passed the explicit equivalent of ``derived_root``.  A
        # genuinely custom scratch override remains available to isolated
        # tests/tools; live Dream callers use the persistent default below.
        requested = Path(override).resolve()
        if requested != derived_root(ledger_dir).resolve():
            return requested / "adjudications"
    return Path(ledger_dir).resolve().parent / "adjudications"


def atomic_write_text(path: str | Path, text: str) -> Path:
    """Write text via a temp file + os.replace so readers never see a
    half-written artifact (PLAN P0-C/P0-D)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        atomic_replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return path


def read_json_or(path: str | Path, default=None):
    """Tolerant JSON read: ``default`` on missing/unparseable. Strict
    readers (schema checks, digest verification) keep their own raises —
    this is only for "absent means default" sites."""
    import json
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def digest_update_file(hasher, name: str, data: bytes) -> None:
    """One framed digest update (name + length + content, NUL-separated) —
    the single framing shared by ledger-chunk scans and frozen-tree
    digests, so a chunk rewrite always changes the digest."""
    hasher.update(name.encode("utf-8"))
    hasher.update(b"\x00")
    hasher.update(str(len(data)).encode("ascii"))
    hasher.update(b"\x00")
    hasher.update(data)
    hasher.update(b"\x00")
