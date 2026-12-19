"""Local derived-media worker: thumbnails first, OCR skeleton
(PLAN-file-image-memory §8, P3).

Responsibility split (§8.1): the importer registers objects; THIS worker
derives bounded, versioned, rebuildable artifacts under the derived root
(``.cache/engram/thumbnails`` etc.); the web/UI layer only REQUESTS and
DISPLAYS, never decodes originals in a request thread; the LLM never
scales or transcodes images.

thumbnail-v1 is a FIXED contract (§8.2): 512x512 box, aspect preserved,
no upscaling, WebP quality 75, EXIF orientation applied to the OUTPUT
only, output metadata stripped. Processor upgrades bump the version
string — the cache key changes, the source asset digest never does.

State machine per (digest, artifact): pending → ready | unsupported |
failed; ready → stale when the processor version moves or the file
disappears. Failures retry with a bound; unsupported is terminal for
the processor version. Clearing the derived root regenerates everything
from originals — that is the definition of derived data.

OCR has no default engine in v1 (§16-5 adopted): requests land in
``unsupported`` with the reason recorded, and a real engine slots into
``_OCR_ENGINES`` later without touching the task schema.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import time
from pathlib import Path

from .. import paths as paths_mod
from .. import replay as replay_mod

THUMBNAIL_V1 = "thumbnail-v1"
THUMBNAIL_MAX_DIM = 512
THUMBNAIL_FORMAT = "WEBP"
THUMBNAIL_QUALITY = 75
_MAX_IMAGE_PIXELS = 64_000_000       # decompression-bomb bound
_MAX_RENDER_PIXELS = 64_000_000      # Poppler -scale-to bound
_POPPLER_TIMEOUT_S = 30.0
_MAX_ATTEMPTS = 3

STATUS_PENDING = "pending"
STATUS_READY = "ready"
STATUS_UNSUPPORTED = "unsupported"
STATUS_FAILED = "failed"
STATUS_STALE = "stale"

# no default OCR engine in v1; a real one registers here
_OCR_ENGINES: dict[str, object] = {}


# ------------------------------------------------------------- cache key

def thumbnail_cache_key(digest: str,
                        processor_version: str = THUMBNAIL_V1) -> str:
    """Framed content-addressed key (r3): every field is length-prefixed
    and NUL-separated — the same framing discipline as
    ``paths.digest_update_file`` — so no concatenation ambiguity can
    ever make two configurations collide on one output."""
    parts = (digest, processor_version,
             f"{THUMBNAIL_MAX_DIM}x{THUMBNAIL_MAX_DIM}",
             THUMBNAIL_FORMAT, str(THUMBNAIL_QUALITY))
    h = hashlib.sha256()
    for part in parts:
        blob = part.encode("utf-8")
        h.update(str(len(blob)).encode("ascii"))
        h.update(b"\x00")
        h.update(blob)
        h.update(b"\x00")
    return "sha256:" + h.hexdigest()


# ---------------------------------------------------------- task states

def _thumbnails_dir(ledger_dir: Path) -> Path:
    return paths_mod.derived_root(ledger_dir) / "thumbnails"


def _state_path(ledger_dir: Path) -> Path:
    return _thumbnails_dir(ledger_dir) / "state.json"


def _load_state(ledger_dir: Path) -> dict:
    return paths_mod.read_json_or(_state_path(ledger_dir), {}) or {}


def _save_state(ledger_dir: Path, state: dict) -> None:
    path = _state_path(ledger_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    paths_mod.atomic_write_text(path, json.dumps(
        state, ensure_ascii=False, sort_keys=True, indent=1))


def _registered_assets(ledger_dir: Path) -> dict[str, dict]:
    conn, _meta = replay_mod.replay(ledger_dir)
    try:
        rows = conn.execute(
            "SELECT digest, payload_json FROM memory_assets").fetchall()
    finally:
        conn.close()
    out = {}
    for digest, payload_json in rows:
        out[digest] = json.loads(payload_json)
    return out


def thumbnail_status(ledger_dir: Path, digest: str) -> dict:
    """Honest current state for one digest: ready/unsupported/failed/
    stale/pending — stale when the recorded processor version is not the
    current one, or a ready file went missing."""
    state = _load_state(ledger_dir)
    entry = state.get(digest) or {}
    status = entry.get("status", STATUS_PENDING)
    if status == STATUS_READY and (
            entry.get("processor_version") != THUMBNAIL_V1
            or not thumbnail_path(ledger_dir, digest).is_file()):
        status = STATUS_STALE
    return {"digest": digest, "status": status,
            "processor_version": entry.get("processor_version"),
            "attempts": entry.get("attempts", 0),
            "error": entry.get("error"),
            "cache_key": thumbnail_cache_key(digest)}


def request_thumbnail(ledger_dir: Path, digest: str) -> dict:
    """Queue-only entry point (§8.1): a UI request thread records
    ``pending`` and returns — it must never decode a large original
    synchronously. The worker pass (``run_pending``) does the work.
    failed/stale/missing entries requeue (attempt history preserved so
    the retry bound continues); pending/ready/unsupported are no-ops."""
    state = _load_state(ledger_dir)
    entry = state.get(digest)
    if entry is not None and entry.get("status") in (
            STATUS_PENDING, STATUS_READY, STATUS_UNSUPPORTED):
        return {"digest": digest, "status": entry["status"],
                "queued": False}
    state[digest] = {"digest": digest, "status": STATUS_PENDING,
                     "processor_version": THUMBNAIL_V1,
                     "attempts": (entry or {}).get("attempts", 0),
                     "updated_at": _now()}
    _save_state(ledger_dir, state)
    return {"digest": digest, "status": STATUS_PENDING, "queued": True}


def run_pending(ledger_dir: Path, *, limit: int | None = None
                ) -> dict[str, dict]:
    """The worker pass: drain pending thumbnail tasks (bounded), leaving
    ready/unsupported/failed states behind. Never touches originals."""
    state = _load_state(ledger_dir)
    assets = _registered_assets(ledger_dir)
    results: dict[str, dict] = {}
    for digest, entry in list(state.items()):
        if entry.get("status") != STATUS_PENDING:
            continue
        if limit is not None and len(results) >= limit:
            break
        payload = assets.get(digest)
        if payload is None:
            entry.update({"status": STATUS_UNSUPPORTED,
                          "error": "digest not registered",
                          "updated_at": _now()})
            results[digest] = {"status": STATUS_UNSUPPORTED}
            continue
        outcome = generate_thumbnail(
            ledger_dir, digest,
            media_type=payload.get("media_type"))
        results[digest] = {"status": outcome["status"]}
        state = _load_state(ledger_dir)   # generate_thumbnail saved it
    return results


def generate_thumbnail(ledger_dir: Path, digest: str, *,
                       media_type: str | None = None) -> dict:
    """Generate (or regenerate) one thumbnail from the ORIGINAL object.
    Bounded: pixel cap, Poppler timeout, attempt cap with categorized
    failure. Updates the state file; never mutates the original."""
    ledger_dir = Path(ledger_dir)
    state = _load_state(ledger_dir)
    entry = state.setdefault(digest, {"digest": digest})
    attempts = int(entry.get("attempts", 0)) + 1
    entry.update({"digest": digest, "processor_version": THUMBNAIL_V1,
                  "attempts": attempts, "updated_at": _now()})
    src = paths_mod.object_path(ledger_dir, digest)
    try:
        if not src.is_file():
            raise _Unsupported("object missing-local")
        if media_type is None:
            payload = _registered_assets(ledger_dir).get(digest) or {}
            media_type = payload.get("media_type")
        blob = _render_source(src, media_type)
        _write_webp(ledger_dir, digest, blob)
    except _Unsupported as exc:
        entry.update({"status": STATUS_UNSUPPORTED, "error": str(exc)})
    except Exception as exc:                    # noqa: BLE001
        category = type(exc).__name__
        if attempts >= _MAX_ATTEMPTS:
            entry.update({"status": STATUS_FAILED,
                          "error": f"{category}: {exc}"})
        else:
            entry.update({"status": STATUS_PENDING,
                          "error": f"{category}: {exc}"})
    else:
        entry.update({"status": STATUS_READY, "error": None})
    state[digest] = entry
    _save_state(ledger_dir, state)
    return {"digest": digest, "status": entry["status"],
            "attempts": attempts, "error": entry.get("error")}


class _Unsupported(Exception):
    """Terminal for this processor version: format/engine unavailable."""


def _render_source(src: Path, media_type: str | None) -> bytes:
    """Original bytes → RGB(A) raster bytes via the versioned pipeline:
    Pillow for PNG/JPEG/WebP (pixel-capped), Poppler first page for PDF
    (bounded scale + timeout), explicit degradation for everything else."""
    if media_type in ("image/png", "image/jpeg", "image/webp"):
        try:
            from PIL import Image, ImageOps
        except ImportError as exc:
            raise _Unsupported(
                "Pillow not installed (pip install"
                " engram-lattice[assets])") from exc
        Image.MAX_IMAGE_PIXELS = _MAX_IMAGE_PIXELS
        with Image.open(src) as im:
            oriented = ImageOps.exif_transpose(im)
            return _encode_webp(oriented)
    if media_type == "application/pdf":
        return _render_pdf(src)
    raise _Unsupported(f"media type {media_type!r} has no v1 processor"
                       " (generic icon shown; original untouched)")


def _render_pdf(src: Path) -> bytes:
    pdftoppm = shutil.which("pdftoppm")
    if pdftoppm is None:
        raise _Unsupported("pdftoppm (Poppler) not found")
    try:
        from PIL import Image
    except ImportError as exc:
        raise _Unsupported(
            "Pillow not installed (pip install"
            " engram-lattice[assets])") from exc
    import os
    import tempfile

    # scratch beside the object's own assets root: same volume, and it
    # is disposable by definition (quarantine never holds final state)
    render_dir = src.parents[3] / "quarantine"
    render_dir.mkdir(parents=True, exist_ok=True)
    fd, png_name = tempfile.mkstemp(prefix="pdfrender-", suffix=".png",
                                    dir=render_dir)
    os.close(fd)
    png = Path(png_name)
    try:
        subprocess.run(
            [pdftoppm, "-f", "1", "-l", "1", "-singlefile",
             "-scale-to", str(THUMBNAIL_MAX_DIM * 2), "-png",
             str(src), str(png.with_suffix(""))],
            check=True, timeout=_POPPLER_TIMEOUT_S,
            capture_output=True)
        Image.MAX_IMAGE_PIXELS = _MAX_RENDER_PIXELS
        with Image.open(png) as im:
            return _encode_webp(im)
    except subprocess.TimeoutExpired as exc:
        raise ValueError(f"pdf render exceeded"
                         f" {_POPPLER_TIMEOUT_S:.0f}s") from exc
    finally:
        png.unlink(missing_ok=True)


def _encode_webp(image) -> bytes:
    from PIL import Image

    Image.MAX_IMAGE_PIXELS = _MAX_IMAGE_PIXELS
    if image.mode not in ("RGB", "RGBA"):
        has_alpha = "A" in image.getbands() or image.mode == "P"
        image = image.convert("RGBA" if has_alpha else "RGB")
    if max(image.size) > THUMBNAIL_MAX_DIM:
        # shrink only — upscale_small_images = false (§8.2)
        image.thumbnail((THUMBNAIL_MAX_DIM, THUMBNAIL_MAX_DIM))
    import io

    buf = io.BytesIO()
    # strip_output_metadata (§8.2): Pillow's WEBP encoder embeds EXIF/ICC
    # only when explicitly passed — the default save writes pixels only
    image.save(buf, format=THUMBNAIL_FORMAT, quality=THUMBNAIL_QUALITY)
    return buf.getvalue()


def _write_webp(ledger_dir: Path, digest: str, blob: bytes) -> None:
    out = thumbnail_path(ledger_dir, digest)
    out.parent.mkdir(parents=True, exist_ok=True)
    import os
    import tempfile

    fd, tmp_name = tempfile.mkstemp(prefix=".thumb-", suffix=".webp",
                                    dir=out.parent)
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(blob)
            fh.flush()
            os.fsync(fh.fileno())
        paths_mod.atomic_replace(tmp, out)
    finally:
        tmp.unlink(missing_ok=True)


def _key_filename(cache_key: str) -> str:
    """Cache key → filesystem-safe name: the ``sha256:`` scheme prefix
    is dropped (a colon is an NTFS alternate-data-stream separator, not
    a legal filename character on Windows)."""
    return cache_key.split(":", 1)[-1] + ".webp"


def thumbnail_counts(ledger_dir: Path) -> dict:
    """Status histogram over every tracked digest (panel/ops view)."""
    state = _load_state(ledger_dir)
    counts: dict[str, int] = {}
    for digest in state:
        status = thumbnail_status(ledger_dir, digest)["status"]
        counts[status] = counts.get(status, 0) + 1
    return counts


def thumbnail_path(ledger_dir: Path, digest: str) -> Path:
    return _thumbnails_dir(ledger_dir) / _key_filename(
        thumbnail_cache_key(digest))


# ------------------------------------------------------------ OCR (v1)

def ocr_status(ledger_dir: Path, digest: str) -> dict:
    """OCR request/status: v1 has NO default engine (§16-5) — requests
    land in ``unsupported`` with the reason recorded; the task schema is
    identical to thumbnails so a real engine slots in without protocol
    change. OCR full text stays in the derived root and never enters
    JSONL; a BOUNDED excerpt reaches the ledger only as an explicit
    event field chosen by a human/AI path."""
    if not _OCR_ENGINES:
        return {"digest": digest, "status": STATUS_UNSUPPORTED,
                "error": "no OCR engine configured in v1"}
    raise NotImplementedError("engine registration arrives with the"
                              " first real engine")


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
