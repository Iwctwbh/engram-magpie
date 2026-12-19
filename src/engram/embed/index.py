"""Queryable view over one valid index dict (``cache.load_index`` output) —
top-k cosine over the cached vectors, with a small LRU query cache."""
from __future__ import annotations

from collections import OrderedDict
from threading import RLock

import numpy as np

from .backends import query_provider
from .cache import PREPROCESS_VERSION
from .similarity import unit_rows

_QUERY_CACHE = OrderedDict()
_QUERY_LOCK = RLock()

class EmbeddingIndex:
    """Queryable view over one VALID index dict (``load_index`` output).

    The query side resolves the provider by the index's OWN recorded
    backend instead of a hardcoded instrument (P1-1.6): semantic search
    works for any backend that can embed online and reports
    offline-only honestly otherwise. ``search`` is the node-level
    retrieval hook the RetrievalService (P1-1.7) builds on.
    """

    def __init__(self, idx: dict | None):
        self._idx = idx or {}
        self._backend = self._idx.get("backend")
        self._query_lock = _QUERY_LOCK
        self._query_cache = _QUERY_CACHE
        self._provider = None
        self._unit: dict[str, np.ndarray] | None = None

    @property
    def valid(self) -> bool:
        return bool(self._idx)

    @property
    def backend(self) -> str | None:
        return self._backend

    @property
    def digest(self) -> str | None:
        return self._idx.get("digest")

    @property
    def query_contract_version(self) -> str | None:
        """The provider's query-side contract (e.g. the Qwen3 retrieval
        instruction prefix), or None for providers without one. Travels
        into traces so a score is always interpretable against the
        contract that produced its query vector."""
        if self._provider is None:
            self._provider = query_provider(self._backend)
        return getattr(self._provider, "query_contract_version", None)

    def query_vector(self, query: str):
        # One provider per index; serialize inference because llama contexts
        # are mutable. Concurrent identical requests share the cached result.
        with self._query_lock:
            try:
                return self._query_vector(query)
            except Exception as exc:  # noqa: BLE001 — optional instruments degrade, never cache failures
                return None, f"query embedding unavailable: {exc}"

    def _query_vector(self, query: str):
        """Embed a query with the SAME instrument that built the index.

        Returns ``(unit_vector, None)`` on success or ``(None, reason)``
        when this backend cannot embed online or the index digest no
        longer matches the local model — both are honest refusals, not
        exceptions: the caller degrades to keyword search.
        """
        if not self.valid:
            return None, 'embedding index is absent'
        if self._provider is None:
            self._provider = query_provider(self._backend)
        provider = self._provider
        if provider is None:
            return None, ("semantic search is offline-only for the"
                          f" {self._backend!r} backend — the agent fills"
                          " vectors at dream time and there is no"
                          " engine-side instrument for live queries;"
                          " rebuild the index with qwen3-gguf or use"
                          " keyword mode")
        if self._idx.get("digest") != provider.digest():
            return None, ("index digest does not match the local model"
                          " — re-run `engram dream` or use keyword mode")
        dimension = np.asarray(self._idx.get("vec")).shape[1]
        key = (type(provider), self._backend, self._idx.get("digest"),
               getattr(provider, "algo", type(provider).__qualname__),
               PREPROCESS_VERSION, getattr(provider, "input_contract", None),
               getattr(provider, "query_contract_version", None),
               dimension, query)
        if key in self._query_cache:
            self._query_cache.move_to_end(key)
            return self._query_cache[key].copy(), None
        vec = np.asarray(provider.embed_query(query), dtype=np.float32)
        if vec.shape != (dimension,) or not np.isfinite(vec).all():
            raise ValueError("query vector has invalid dimension or nonfinite values")
        norm = float(np.linalg.norm(vec))
        if norm <= 0 or not np.isfinite(norm):
            raise ValueError("query vector has invalid norm")
        unit = (vec / norm).astype(np.float32)
        self._query_cache[key] = unit
        if len(self._query_cache) > 128:
            self._query_cache.popitem(last=False)
        return unit.copy(), None

    def raw_vectors(self) -> dict[str, np.ndarray]:
        """id -> RAW (unnormalized) vector — the legacy basis kept for
        callers that need pre-normalization semantics (eval baselines,
        signal ablations)."""
        ids = self._idx.get("ids") or ()
        vec = np.asarray(self._idx.get("vec"), dtype=np.float32)
        if len(ids) == 0 or vec.size == 0:
            return {}
        return {str(i): vec[r] for r, i in enumerate(ids)}

    def unit_vectors(self) -> dict[str, np.ndarray]:
        """id -> UNIT vector, computed once per index view and cached on
        it. The member-level cosine basis (P2 member-top2): normalize
        once here instead of per member per query. Replaces the retired
        row-mean matrix cache (ROW_VEC_CACHE)."""
        if self._unit is None:
            ids = self._idx.get("ids") or ()
            vec = np.asarray(self._idx.get("vec"), dtype=np.float32)
            if len(ids) == 0 or vec.size == 0:
                self._unit = {}
            else:
                unit = unit_rows(vec)
                self._unit = {str(i): unit[r] for r, i in enumerate(ids)}
        return self._unit

    def search(self, query_vector, k: int,
               allowed: set[str] | None = None,
               ann=None, nprobe: int = 4) -> list[tuple[float, str]]:
        """Node-level top-k cosine against the index vectors:
        ``[(score, id)]`` sorted ``(-score, id)``. ``allowed`` is an
        optional id set hard filter (status/scope gates stay in code,
        review §11.4 — the index never widens them).

        ``ann`` (P2-2.9): an optional prebuilt ``engram.ann.IVFIndex``
        over this index's (ids, vectors). The exact scan stays the
        DEFAULT — ANN is opt-in per call site, and the offline benchmark
        (scripts/bench_recall.py) decides when the trade is worth it at
        a given scale. The ANN path applies the same ``allowed`` hard
        filter and the same ``(-score, id)`` ordering contract."""
        ids = list(self._idx.get("ids") or ())
        if not ids or k <= 0:
            return []
        if ann is not None:
            return ann.search(query_vector, k, nprobe=nprobe,
                              allowed=allowed)
        unit = unit_rows(np.asarray(self._idx["vec"], dtype=np.float32))
        qv = np.asarray(query_vector, dtype=np.float32)
        qn = float(np.linalg.norm(qv)) or 1.0
        sims = (unit @ (qv / qn)).astype(np.float32)
        candidates = (i for i in range(len(ids))
                      if allowed is None or ids[i] in allowed)
        order = sorted(candidates, key=lambda i: (-float(sims[i]), ids[i]))
        return [(float(sims[i]), ids[i]) for i in order[:k]]

    def build_ann(self, nlist: int | None = None):
        """Build (or rebuild) the optional IVF index over this index's
        vectors (P2-2.9). Deterministic — same inputs, same index. The
        caller holds it in memory; it is derived cache, never persisted
        truth."""
        from ..ann import IVFIndex

        ids = list(self._idx.get("ids") or ())
        if not ids:
            return None
        return IVFIndex(ids, np.asarray(self._idx["vec"], dtype=np.float32),
                        nlist=nlist)


