"""Embedding instruments: backend registry, three providers, and the
unified Provider protocol (review §11.3).

Backends:
  qwen3-gguf  local Qwen3-Embedding-0.6B GGUF via llama.cpp
  agent       file protocol — an external instrument fills the npz
  api         OpenAI-compatible remote endpoint (local configuration)
"""
from __future__ import annotations

import hashlib
import json
import urllib.error
import urllib.request
from pathlib import Path
from threading import RLock
from typing import Protocol

import numpy as np

from ..connections import config, connection_proxy, resolve_connection, valid_url
from ..domain.codec import content_sha256
from ..fingerprints import content_hash
from ..paths import atomic_write_text
from .cache import (
    _MANIFEST_NAME,
    _REQUEST_NAME,
    INPUT_CONTRACT,
    _index_matches,
    _load_valid,
    _read_npz,
    _write_manifest,
)

DEFAULT_BACKEND = "qwen3-gguf"
QWEN3_CONTEXT_LIMIT = 32768

# Qwen3-Embedding retrieval contract (model card usage): QUERIES carry a
# fixed task instruction, documents stay raw. Provider-specific — the
# OpenAI-compatible ApiBackend serves arbitrary models where this prefix
# would be wrong, and the agent backend has no online query path at all.
# Bumping the instruction text bumps QUERY_CONTRACT_VERSION so query
# caches and traces invalidate honestly (document vectors are untouched:
# the query side is never persisted).
QUERY_INSTRUCTION = ("Instruct: Given a user query, retrieve relevant"
                     " memory passages.\nQuery: ")
QUERY_CONTRACT_VERSION = "qwen3-instruct-v1"


class EmbeddingProvider(Protocol):
    """The unified provider surface (review §11.3 / P1-1.6): identity
    digest, batch embedding, and LIVE query embedding. A backend whose
    instrument cannot embed new text at query time (agent) is not a
    provider — query_provider returns None for it."""
    name: str
    algo: str

    def digest(self) -> str: ...

    def embed(self, texts: list[str]) -> np.ndarray: ...

    def embed_query(self, query: str) -> np.ndarray: ...


class InputTooLong(ValueError):
    def __init__(self, position, count, limit=QWEN3_CONTEXT_LIMIT):
        self.position, self.count = position, count
        super().__init__(f"embedding input {position}: {count} tokens exceeds limit {limit} (input is not truncated)")


def backend_name(cli: str | None = None) -> str:
    if cli:
        return cli
    from ..connections import config
    return config().get("embed_backend") or DEFAULT_BACKEND


# ---------------------------------------------------------------- qwen3-gguf

class Qwen3Backend:
    name = "qwen3-gguf"
    algo = "qwen3-embedding-0.6b/gguf-q8_0/llama.cpp"
    _model = None
    _digest: str | None = None
    input_contract = INPUT_CONTRACT
    query_contract_version = QUERY_CONTRACT_VERSION

    def __init__(self):
        self._lock = RLock()
        self._capacity = 1024

    def model_path(self) -> Path:
        import os
        env = os.environ.get("ENGRAM_EMBED_MODEL")
        if env:
            return Path(env)
        from huggingface_hub import hf_hub_download, try_to_load_from_cache
        repo = "Qwen/Qwen3-Embedding-0.6B-GGUF"
        filename = "Qwen3-Embedding-0.6B-Q8_0.gguf"
        cached = try_to_load_from_cache(repo, filename)
        if isinstance(cached, str):
            return Path(cached)
        return Path(hf_hub_download(repo_id=repo, filename=filename))

    def digest(self) -> str:
        """First 16 hex of the model file sha256 (once, sidecar-cached)."""
        if self._digest is None:
            p = self.model_path()
            sidecar = p.with_suffix(p.suffix + ".sha256")
            if sidecar.is_file():
                self._digest = \
                    sidecar.read_text(encoding="utf-8").strip()[:16]
            else:
                h = hashlib.sha256()
                with p.open("rb") as fh:
                    for chunk in iter(lambda: fh.read(1 << 20), b""):
                        h.update(chunk)
                self._digest = h.hexdigest()[:16]
                sidecar.write_text(h.hexdigest(), encoding="utf-8")
        return self._digest

    def embed(self, texts: list[str]) -> np.ndarray:
        with self._lock:
            return self._embed_checked(texts)

    def _embed_checked(self, texts: list[str]) -> np.ndarray:
        if self._model is None:
            from llama_cpp import Llama
            self._model = Llama(model_path=str(self.model_path()),
                                embedding=True, n_ctx=self._capacity,
                                n_batch=self._capacity, n_ubatch=self._capacity,
                                verbose=False)
        # Match Llama.embed tokenization exactly, including special tokens.
        # Validate the whole batch before performing any inference.
        self.last_token_counts = []
        for position, text in enumerate(texts):
            count = len(self._model.tokenize(text.encode("utf-8")))
            self.last_token_counts.append(count)
            if count > QWEN3_CONTEXT_LIMIT:
                raise InputTooLong(position, count)
        longest = max(self.last_token_counts, default=0)
        if longest > self._capacity:
            from llama_cpp import Llama
            capacity = min(QWEN3_CONTEXT_LIMIT, 1 << (longest - 1).bit_length())
            self._model.close()
            self._model = None
            self._capacity = capacity
            self._model = Llama(model_path=str(self.model_path()),
                                embedding=True, n_ctx=capacity, n_batch=capacity,
                                n_ubatch=capacity, verbose=False)
        return np.asarray(self._model.embed(list(texts), truncate=False),
                          dtype=np.float32)

    # unified provider surface (review §11.3 / P1-1.6)
    def embed_documents(self, texts: list[str]) -> np.ndarray:
        return self.embed(texts)

    def embed_query(self, query: str) -> np.ndarray:
        # Count the instruction against the model context as well;
        # never silently truncate a query that crosses the boundary.
        return self.embed([QUERY_INSTRUCTION + query])[0]


# ---------------------------------------------------------------- agent

class AgentBackend:
    """Engine exports the request; the agent fills the npz with any
    instrument it chooses, declaring model + digest honestly. The engine
    validates the npz locally and writes the manifest itself — the agent
    never touches engine-owned metadata."""
    name = "agent"

    def ensure(self, vdir: Path, ids: list[str], texts: list[str]) -> dict:
        idx = _load_valid(vdir)
        if _index_matches(idx, "agent", ids, texts):
            return idx
        raw = _read_npz(vdir)
        request = self._read_request(vdir)
        # The request digest is a handshake, not just metadata. Without it,
        # an old npz left behind after a same-id text edit could be adopted
        # again as a "fresh" fill as soon as the stale manifest is removed.
        if raw and request and raw["ids"] == list(ids) and \
                raw.get("request_digest") == request.get("request_digest"):
            _write_manifest(vdir, backend="agent", model=raw["model"],
                            model_digest=raw["digest"], ids=ids,
                            texts=texts, dimension=raw["vec"].shape[1],
                            npz_digest=raw["file_digest"])
            adopted = _load_valid(vdir)
            if adopted is not None:
                (vdir / _REQUEST_NAME).unlink(missing_ok=True)
                return adopted
        self._write_request(vdir, ids, texts)
        raise RuntimeError(
            f"agent backend: vectors missing or stale — request written to"
            f" {vdir / _REQUEST_NAME}; fill embeddings.npz (keys: ids in the"
            f" same order, vec float32 [n, d], model, dg, request_digest),"
            f" re-run")

    @staticmethod
    def _read_request(vdir: Path) -> dict | None:
        path = vdir / _REQUEST_NAME
        if not path.is_file():
            return None
        try:
            request = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        return request if isinstance(request, dict) else None

    @staticmethod
    def _write_request(vdir: Path, ids: list[str], texts: list[str]) -> None:
        # issuing a request retires any manifest vouching for stale vectors
        (vdir / _MANIFEST_NAME).unlink(missing_ok=True)
        content_hashes = {i: content_hash(t) for i, t in zip(ids, texts)}
        request_body = {
            "schema_version": 1,
            "ids": list(ids),
            "content_hashes": content_hashes,
        }
        request_digest = content_sha256(request_body)
        atomic_write_text(vdir / _REQUEST_NAME, json.dumps({
            "what": "embed these texts and write embeddings.npz next to"
                    " this file with keys: ids (list, same order), vec"
                    " (float32 [n, d], cosine-comparable), model (str),"
                    " dg (str digest), request_digest (copy exactly from"
                    " this request)",
            "schema_version": 1,
            "request_digest": request_digest,
            "ids": list(ids),
            "texts": list(texts),
            "content_hashes": content_hashes,
            "note": "any instrument is fine (embedding API or local model)"
                    " — declare model + digest honestly; the engine"
                    " validates the npz and records the manifest itself;"
                    " the digest travels into the baseline package",
        }, ensure_ascii=False, indent=2))



def query_provider(backend: str | None):
    """The provider able to embed LIVE query text for ``backend``, or
    None when the backend is offline-only (review §11.3 / P1-1.6).

    qwen3-gguf embeds online. The agent backend fills the npz with any
    external instrument at dream time via the file protocol; there is
    no engine-side instrument to embed NEW text at query time, so its
    indexes honestly answer "offline Dream only" instead of failing a
    digest check against a hardcoded instrument the index never used.
    """
    if backend_name(backend) in ("api", "magpie"):
        return ApiBackend()
    if backend_name(backend) == "qwen3-gguf":
        return Qwen3Backend()
    return None



# ------------------------------------------------- openai-compatible api

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

class ApiBackend:
    # EmbeddingProvider contract (name/algo identity): "api" mirrors the
    # CLI --backend choice; algo derives per-connection in __init__.
    name = "api"

    def __init__(self, data=None):
        data = config() if data is None else data
        if data.get('embedding_connection') == 'magpie':
            from engram_web.core import magpie
            self.connection = magpie.connection(data.get('embedding_model') or '')
        else:
            self.connection = resolve_connection(data, data.get('embedding_connection'))
        self.model = data.get('embedding_model') or ''
        self.url = self.connection.get('base_url', '').rstrip('/')
        if not self.model or not valid_url(self.url):
            raise ValueError('API 向量需要有效连接地址和向量模型名称')
        self.algo = 'openai-compatible/' + self.model
        self.revision = data.get('embedding_revision', '')
    def digest(self):
        identity = json.dumps([self.url, self.model, self.revision], separators=(',', ':'))
        return 'api-config-sha256:' + hashlib.sha256(identity.encode()).hexdigest()
    def embed(self, texts):
        vectors = []
        opener = urllib.request.build_opener(NoRedirect(), connection_proxy(self.connection))
        # DashScope limits the number of inputs per request by model family.
        batch = {
            "text-embedding-v3": 10,
            "text-embedding-v4": 10,
            "qwen3.7-text-embedding": 20,
            "qwen3.7-text-embedding-flash": 20,
        }.get(self.model.rsplit("/", 1)[-1], 32)
        for start in range(0, len(texts), batch):
            chunk = texts[start:start + batch]
            headers = {'Content-Type': 'application/json'}
            if self.connection.get('api_key'): headers['Authorization'] = 'Bearer ' + self.connection['api_key']
            req = urllib.request.Request(self.url + '/embeddings', data=json.dumps({'model': self.model, 'input': chunk, 'encoding_format': 'float'}).encode(), headers=headers)
            try:
                with opener.open(req, timeout=getattr(self, "request_timeout", 60)) as r:
                    raw = r.read(16_000_001)
                if len(raw) > 16_000_000: raise ValueError('向量 API 响应过大')
                rows = json.loads(raw)['data']
                if sorted(x['index'] for x in rows) != list(range(len(chunk))): raise ValueError('向量 API 返回的序号不完整')
                vectors.extend(x['embedding'] for x in sorted(rows, key=lambda x:x['index']))
            except urllib.error.HTTPError as e:
                e.close()
                raise ValueError(f'向量 API 请求失败（HTTP {e.code}）') from None
            except (urllib.error.URLError, TimeoutError):
                raise ValueError('向量 API 无法连接或超时') from None
            except (KeyError, TypeError, json.JSONDecodeError):
                raise ValueError('向量 API 响应格式不正确') from None
        result = np.asarray(vectors, dtype=np.float32)
        if result.ndim != 2 or not result.shape[1] or not np.isfinite(result).all() or np.any(np.linalg.norm(result,axis=1)==0):
            raise ValueError('向量 API 返回了无效向量')
        return result

    def embed_documents(self, texts: list[str]) -> np.ndarray:
        return self.embed(texts)

    def embed_query(self, query: str) -> np.ndarray:
        # D4: the API backend CAN answer live queries — without this the
        # query surface degraded to keyword mode on every API-built index.
        return self.embed([query])[0]
