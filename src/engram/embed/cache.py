"""Vector cache: npz + manifest IO, validity contract, ensure_index facade.

A cache is a HIT only when manifest and npz agree with each other AND the
manifest matches the current backend, model digest, preprocess version, id
list, and every per-text content_hash (PLAN P0-C)."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path

import numpy as np

from ..fingerprints import PREPROCESS_VERSION, content_hash
from ..paths import atomic_replace, atomic_write_text, vectors_dir

SCHEMA_VERSION = 1
INPUT_CONTRACT = "raw-utf8/no-prefix/tokenizer-specials/reject-over-32768/v2"
_NPZ_NAME = "embeddings.npz"
_MANIFEST_NAME = "manifest.json"
_REQUEST_NAME = "embed-request.json"

def _file_digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return "sha256:" + h.hexdigest()


def _members(ids: list[str], texts: list[str]) -> list[dict]:
    return [{"id": i, "content_hash": content_hash(t)}
            for i, t in zip(ids, texts)]


def _vec_error(ids: list[str], vec: np.ndarray) -> str | None:
    """Structural validation of an embedding matrix (PLAN P0-C)."""
    if not isinstance(ids, list) or not ids or \
            any(not isinstance(i, str) or not i for i in ids):
        return "ids must be a non-empty list of non-empty strings"
    if not isinstance(vec, np.ndarray) or vec.ndim != 2 or \
            vec.shape[0] != len(ids) or vec.shape[1] == 0:
        return f"vec must be 2D with shape [{len(ids)}, d]"
    if not np.issubdtype(vec.dtype, np.floating):
        return "vec dtype must be floating point"
    if not np.isfinite(vec).all():
        return "vec contains NaN/Inf"
    if float(np.min(np.linalg.norm(vec, axis=1))) <= 0.0:
        return "vec contains a zero vector row"
    return None


# ---------------------------------------------------------------- raw files

def _read_npz(vdir: Path) -> dict | None:
    """Load + structurally validate the npz; None when absent/invalid."""
    path = vdir / _NPZ_NAME
    if not path.is_file():
        return None
    try:
        with open(path, "rb") as fh:
            z = np.load(fh, allow_pickle=False)
            ids = [str(i) for i in z["ids"]]
            vec = np.asarray(z["vec"])
            model = str(z["model"])
            dg = str(z["dg"])
            request_digest = str(z["request_digest"]) \
                if "request_digest" in z.files else None
    except Exception:  # noqa: BLE001 — ANY unreadable cache is just stale
        return None
    if _vec_error(ids, vec) is not None:
        return None
    return {"ids": ids, "vec": vec.astype(np.float32, copy=False),
            "model": model, "digest": dg,
            "request_digest": request_digest,
            "file_digest": _file_digest(path)}


def _read_manifest(vdir: Path) -> dict | None:
    path = vdir / _MANIFEST_NAME
    if not path.is_file():
        return None
    try:
        m = json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
        return None
    if not isinstance(m, dict) or m.get("schema_version") != SCHEMA_VERSION:
        return None
    return m


def _write_npz(vdir: Path, ids: list[str], vecs: np.ndarray,
               model: str, dg: str) -> str:
    """Atomically write the npz; returns the file digest of the bytes on
    disk after replacement."""
    vecs = np.asarray(vecs, dtype=np.float32)
    vdir.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{_NPZ_NAME}.", suffix=".tmp", dir=vdir)
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as fh:
            np.savez_compressed(fh, ids=np.asarray(ids), vec=vecs,
                                model=np.asarray(model), dg=np.asarray(dg))
            fh.flush()
            os.fsync(fh.fileno())
        digest = _file_digest(tmp)
        atomic_replace(tmp, vdir / _NPZ_NAME)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return digest


def _write_manifest(vdir: Path, *, backend: str, model: str,
                    model_digest: str, ids: list[str], texts: list[str],
                    dimension: int, npz_digest: str,
                    reused: int = 0, embedded: int | None = None,
                    token_counts: dict | None = None) -> dict:
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "backend": backend,
        "model": model,
        "model_digest": model_digest,
        "preprocess_version": PREPROCESS_VERSION,
        "members": _members(ids, texts),
        "dimension": int(dimension),
        "vectors_digest": npz_digest,
        "build": {"reused": int(reused),
                  "embedded": len(ids) if embedded is None else int(embedded)},
    }
    if backend == "qwen3-gguf":
        manifest["input_contract"] = INPUT_CONTRACT
        manifest["token_counts"] = token_counts or {}
    atomic_write_text(vdir / _MANIFEST_NAME,
                      json.dumps(manifest, ensure_ascii=False, indent=2))
    return manifest


# ---------------------------------------------------------------- facade IO

def _load_valid(vdir: Path) -> dict | None:
    """Full-validity load: manifest ↔ npz agreement, or None (stale)."""
    m = _read_manifest(vdir)
    if m is None:
        return None
    if m.get("backend") == "qwen3-gguf" and \
            m.get("input_contract") != INPUT_CONTRACT:
        return None
    z = _read_npz(vdir)
    if z is None:
        return None
    members = m.get("members")
    if not isinstance(members, list):
        return None
    if any(not isinstance(member, dict)
           or not isinstance(member.get("id"), str)
           or not isinstance(member.get("content_hash"), str)
           for member in members):
        return None
    if z["file_digest"] != m.get("vectors_digest"):
        return None
    if z["ids"] != [mem["id"] for mem in members]:
        return None
    if z["vec"].shape[1] != m.get("dimension"):
        return None
    if z["model"] != m.get("model") or z["digest"] != m.get("model_digest"):
        return None
    if m.get("preprocess_version") != PREPROCESS_VERSION:
        return None
    return {"ids": z["ids"], "vec": z["vec"], "model": z["model"],
            "digest": z["digest"], "backend": m.get("backend"),
            "manifest": m, "manifest_digest": _file_digest(vdir / _MANIFEST_NAME),
            "npz_path": str(vdir / _NPZ_NAME)}


def load_index(ledger_dir: Path, derived_override: str | Path | None = None
               ) -> dict | None:
    """Valid vector index for a ledger, or None when stale/absent."""
    return _load_valid(vectors_dir(ledger_dir, derived_override))


def _index_matches(idx: dict | None, backend: str, ids: list[str],
                   texts: list[str],
                   live_model_digest: str | None = None) -> bool:
    """A cache HIT: same backend, same model, same ids in order, and every
    text's content hash unchanged (PLAN P0-C)."""
    if idx is None:
        return False
    m = idx.get("manifest") or {}
    if m.get("backend") != backend:
        return False
    if live_model_digest is not None and \
            m.get("model_digest") != live_model_digest:
        return False
    members = m.get("members") or []
    if [mem.get("id") for mem in members] != list(ids):
        return False
    want = {mem.get("id"): mem.get("content_hash") for mem in members}
    return all(want.get(i) == content_hash(t) for i, t in zip(ids, texts))




# ---------------------------------------------------------------- facade

def ensure_index(ledger_dir: Path, ids: list[str], texts: list[str],
                 backend: str | None = None,
                 derived_override: str | Path | None = None) -> dict:
    """Return a valid index {ids, vec, model, digest, backend, manifest},
    building or requesting it via the configured backend when stale."""
    # lazy: providers import this module's raw IO for the agent file
    # protocol, so the top of this file never imports backends.
    from .backends import AgentBackend, InputTooLong, backend_name, query_provider
    name = backend_name(backend)
    vdir = vectors_dir(ledger_dir, derived_override)
    if not ids:
        return {"ids": [], "vec": np.zeros((0, 1), dtype=np.float32),
                "model": f"empty/{name}", "digest": "empty",
                "backend": name, "manifest": None,
                "manifest_digest": None,
                "npz_path": str(vdir / _NPZ_NAME)}
    if name == "agent":
        return AgentBackend().ensure(vdir, ids, texts)
    idx = _load_valid(vdir)
    b = query_provider(name)
    if b is None:
        raise ValueError(f"unsupported embedding backend: {name}")
    live_digest = b.digest()
    if _index_matches(idx, name, ids, texts,
                      live_model_digest=live_digest):
        return idx

    # Incremental local rebuild: reuse rows whose semantic input and model
    # digest are unchanged, embedding only new/edited texts. The final npz is
    # still a compact dense matrix; no vector database is needed at this scale.
    reusable: dict[str, np.ndarray] = {}
    old_hashes: dict[str, str | None] = {}
    if idx is not None:
        manifest = idx.get("manifest") or {}
        if manifest.get("backend") == name and \
                manifest.get("model_digest") == live_digest:
            old_hashes = {member.get("id"): member.get("content_hash")
                          for member in manifest.get("members") or []}
            reusable = {
                mid: vec for mid, vec in zip(idx["ids"], idx["vec"])
                if old_hashes.get(mid) is not None
            }
    missing = [(pos, mid, text) for pos, (mid, text)
               in enumerate(zip(ids, texts))
               if mid not in reusable or old_hashes.get(mid) != content_hash(text)]
    try:
        fresh = b.embed([text for _, _, text in missing]) if missing else None
    except InputTooLong as exc:
        raise ValueError(f"memory_id={missing[exc.position][1]}: {exc}") from exc
    token_counts = dict((idx or {}).get('manifest', {}).get('token_counts') or {})
    token_counts.update({mid: count for (_, mid, _), count in
                         zip(missing, getattr(b, 'last_token_counts', []))})
    if fresh is not None:
        err = _vec_error([mid for _, mid, _ in missing], fresh)
        if err is not None:
            raise ValueError(f"qwen3-gguf produced invalid vectors: {err}")
    dimension = (fresh.shape[1] if fresh is not None
                 else next(iter(reusable.values())).shape[0])
    if reusable and any(vec.shape[0] != dimension for vec in reusable.values()):
        # A backend claiming the same digest changed dimensions. Fail closed
        # by rebuilding everything instead of mixing incompatible spaces.
        reusable = {}
        missing = [(pos, mid, text) for pos, (mid, text)
                   in enumerate(zip(ids, texts))]
        try:
            fresh = b.embed(texts)
        except InputTooLong as exc:
            raise ValueError(f"memory_id={ids[exc.position]}: {exc}") from exc
        token_counts = dict(zip(ids, getattr(b, 'last_token_counts', [])))
        err = _vec_error(list(ids), fresh)
        if err is not None:
            raise ValueError(f"qwen3-gguf produced invalid vectors: {err}")
        dimension = fresh.shape[1]
    vecs = np.empty((len(ids), dimension), dtype=np.float32)
    missing_ids = {mid for _, mid, _ in missing}
    for pos, mid in enumerate(ids):
        if mid in reusable and mid not in missing_ids:
            vecs[pos] = reusable[mid]
    if fresh is not None:
        for row, (pos, _, _) in enumerate(missing):
            vecs[pos] = fresh[row]
    err = _vec_error(list(ids), vecs)
    if err is not None:
        raise ValueError(f"qwen3-gguf produced invalid vectors: {err}")
    npz_digest = _write_npz(vdir, list(ids), vecs, b.algo, live_digest)
    _write_manifest(vdir, backend=name, model=b.algo,
                    model_digest=live_digest, ids=list(ids), texts=texts,
                    dimension=vecs.shape[1], npz_digest=npz_digest,
                    reused=len(ids) - len(missing), embedded=len(missing),
                    token_counts={mid: token_counts[mid] for mid in ids if mid in token_counts})
    return _load_valid(vdir)


