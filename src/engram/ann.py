"""IVF-flat approximate nearest-neighbour index (P2-2.9, review §11/§6.4).

At personal scale (hundreds to a few thousand vectors) the exact scan in
``EmbeddingIndex.search`` is the right answer — it is simple, bit-stable
and already fast. This module exists for the scale crossover: an IVF
(inverted-file) index over unit vectors that probes only the ``nprobe``
nearest centroids, trading recall for sub-linear scan time. The offline
benchmark (``scripts/bench_recall.py``) measures exactly that trade and
is the DECIDER for when a deployment should flip the live query path to
ANN; until then the exact path stays the default (§11.4: vector is a
recall candidate source, never an authority).

Determinism contract: no RNG anywhere — centroids initialize from
evenly-strided rows, k-means runs to assignment stability (bounded
iterations), ties break by (‑score, id). The same build inputs always
produce the same index and the same search answers.
"""
from __future__ import annotations

import numpy as np

_MAX_KMEANS_ITERS = 25


def _unit_rows(vectors: np.ndarray) -> np.ndarray:
    """L2-normalize row-wise; zero vectors stay zero (cosine 0 to all)."""
    norms = np.linalg.norm(vectors, axis=1, keepdims=True)
    safe = np.where(norms == 0.0, 1.0, norms)
    return vectors / safe


class IVFIndex:
    """Inverted-file index over ``(ids, vectors)``.

    ``nprobe = nlist`` degenerates to the exact scan restricted to the
    same normalization — that property is pinned by tests and used by
    the benchmark as the recall baseline comparator."""

    def __init__(self, ids: list[str], vectors, *, nlist: int | None = None):
        self.ids = [str(i) for i in ids]
        vec = np.asarray(vectors, dtype=np.float32)
        if vec.ndim != 2 or len(self.ids) != vec.shape[0]:
            raise ValueError("ids and vectors (2-D, aligned rows) required")
        self._rows = _unit_rows(vec) if len(self.ids) else \
            np.zeros((0, vec.shape[1] if vec.ndim == 2 else 0), np.float32)
        n = len(self.ids)
        self.nlist = nlist if nlist else max(1, round(n ** 0.5))
        self.nlist = max(1, min(self.nlist, max(n, 1)))
        self._centroids: np.ndarray | None = None
        self._buckets: list[list[int]] = [[] for _ in range(self.nlist)]
        if n:
            self._build()

    # ------------------------------------------------------------ build

    def _build(self) -> None:
        n = self._rows.shape[0]
        # deterministic init: evenly strided rows (no RNG — the same
        # inputs always build the same index)
        init_idx = [i * n // self.nlist for i in range(self.nlist)]
        centroids = self._rows[init_idx].copy()
        prev_assign: np.ndarray | None = None
        for _ in range(_MAX_KMEANS_ITERS):
            # cosine on unit rows == dot; ties break toward the lower
            # centroid index via argmax over equal values
            sims = self._rows @ centroids.T          # (n, nlist)
            assign = np.argmax(sims, axis=1)
            if prev_assign is not None and np.array_equal(assign, prev_assign):
                break
            prev_assign = assign
            for c in range(self.nlist):
                members = self._rows[assign == c]
                if len(members):
                    centroids[c] = _unit_rows(members.mean(axis=0,
                                                           keepdims=True))[0]
        # final assignment against the settled centroids
        sims = self._rows @ centroids.T
        assign = np.argmax(sims, axis=1)
        self._centroids = centroids
        self._buckets = [[] for _ in range(self.nlist)]
        for row in range(n):
            self._buckets[int(assign[row])].append(row)
        # per-bucket row arrays make the probe scan one fancy-index + one
        # matmul instead of a Python-level per-row dot loop (the loop
        # measured slower than the exact BLAS scan at every scale — the
        # benchmark report in §20 exists because of that measurement)
        self._bucket_arrays = [
            np.asarray(b, dtype=np.int64) for b in self._buckets]

    # ------------------------------------------------------------ query

    def search(self, query_vector, k: int, *, nprobe: int = 4,
               allowed: set[str] | None = None) -> list[tuple[float, str]]:
        """Top-k ``(cosine, id)`` over the ``nprobe`` nearest buckets,
        ``(-score, id)`` ordered. ``allowed`` is a hard id filter applied
        BEFORE ranking within the probed candidates — the index never
        widens visibility (§11.4). Probing never grows silently: if the
        probe finds fewer than k, that is the honest answer (raise
        ``nprobe`` — ``nprobe >= nlist`` is the exact scan)."""
        if self._centroids is None or not self.ids or k <= 0:
            return []
        qv = np.asarray(query_vector, dtype=np.float32).ravel()
        norm = float(np.linalg.norm(qv))
        if norm == 0.0:
            return []
        qv = (qv / norm).astype(np.float32)
        nprobe = max(1, min(int(nprobe), self.nlist))
        centroid_sims = self._centroids @ qv
        probed = sorted(range(self.nlist),
                        key=lambda c: (-float(centroid_sims[c]), c))[:nprobe]
        arrays = [self._bucket_arrays[c] for c in probed
                  if len(self._bucket_arrays[c])]
        # an empty probe (empty clusters happen after k-means collapse)
        # is the honest zero-answer case, never an error
        rows = np.concatenate(arrays) if arrays \
            else np.empty(0, dtype=np.int64)
        if len(rows) == 0:
            return []
        if allowed is not None:
            keep = np.fromiter((self.ids[r] in allowed for r in rows),
                               dtype=bool, count=len(rows))
            rows = rows[keep]
            if len(rows) == 0:
                return []
        sims = self._rows[rows] @ qv
        scored = sorted(
            ((float(sims[i]), self.ids[int(rows[i])])
             for i in range(len(rows))),
            key=lambda p: (-p[0], p[1]))
        return scored[:k]
