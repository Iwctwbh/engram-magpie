"""Dream-side cosine math: matrix, unit rows, pair table, blocked top-k.
Retrieval ranking does not use these; the dream cluster does."""
from __future__ import annotations

import numpy as np


def cosine_matrix(vecs: np.ndarray) -> np.ndarray:
    norms = np.linalg.norm(vecs, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    unit = vecs / norms
    return unit @ unit.T


def unit_rows(vecs: np.ndarray) -> np.ndarray:
    """L2-normalized rows (float32); the shared basis for pair lookups."""
    vecs = np.asarray(vecs, dtype=np.float32)
    norms = np.linalg.norm(vecs, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    return (vecs / norms).astype(np.float32)


class CosineTable:
    """Pairwise cosine lookup that never requires the full N×N matrix.

    Dense-backed when an exact matrix is affordable (n ≤ FULL_SCAN_MAX);
    otherwise computed lazily from pre-normalized rows, memoized, and
    optionally seeded with the cosines from the candidate-generation GEMM
    so selection and clustering agree bit-for-bit (review §11.1 / P0-0.4).
    """

    def __init__(self, unit: np.ndarray | None = None,
                 dense: np.ndarray | None = None,
                 seed: dict | None = None):
        self._unit = unit
        self._dense = dense
        self._memo: dict[tuple[int, int], float] = dict(seed or {})

    def pair(self, i: int, j: int) -> float:
        if i == j:
            return 1.0
        if self._dense is not None:
            return float(self._dense[i, j])
        key = (i, j) if i < j else (j, i)
        value = self._memo.get(key)
        if value is None:
            value = float(self._unit[i] @ self._unit[j])
            self._memo[key] = value
        return value


def topk_neighbor_pairs(vecs: np.ndarray, k: int, floor: float,
                        ids: list[str], block_rows: int = 512
                        ) -> tuple[set[tuple[int, int]], dict]:
    """Deterministic per-row top-k neighbour pairs via blocked GEMM.

    Peak extra memory is O(block_rows × N) — the full N×N matrix is never
    materialized (10k nodes: a 512-row block costs ~20MB instead of the
    400MB full matrix; 100k nodes stay bounded instead of ~40GB). Ties
    break by node id, matching the previous all-pairs semantics: the
    argpartition bracket is widened to the WHOLE tie group at the cutoff
    value before exact (-cos, id) ordering, because argpartition's subset
    choice inside a tie group is a NumPy implementation detail — relying
    on it would let a NumPy upgrade change content-addressed dream output
    with zero input change. (Duplicated texts make exact cosine ties the
    norm, not an edge case; the all-tied worst case degrades to one
    O(N log N) sort per row, transient int indices only.) ``ids`` must
    therefore be sorted ascending (dream loads nodes ORDER BY memory_id).
    Returns the deduplicated (i<j) pair set and the cosine of every
    selected pair, taken from the same GEMM pass so candidate selection
    and cluster gates read identical values.
    """
    unit = unit_rows(vecs)
    n = unit.shape[0]
    pairs: set[tuple[int, int]] = set()
    pair_cos: dict[tuple[int, int], float] = {}
    if n <= 1:
        return pairs, pair_cos
    take = min(k + 1, n)              # +1: self is in every neighbourhood
    for start in range(0, n, block_rows):
        stop = min(start + block_rows, n)
        sims = unit[start:stop] @ unit.T          # (block, N) float32
        for r in range(stop - start):
            i = start + r
            row = sims[r]
            # cheap bracket: k+1 largest by value, then widen to the full
            # tie group at the cutoff so the (-cos, id) ordering — not
            # argpartition internals — decides which tied rows are picked
            part = np.argpartition(-row, take - 1)[:take]
            cut = float(row[part].min())
            cand = np.flatnonzero(row >= cut)
            candidates = sorted(
                (int(j) for j in cand if int(j) != i),
                key=lambda j: (-float(row[j]), ids[j]))
            for j in candidates[:k]:
                if row[j] < floor:
                    break               # sorted descending — rest are lower
                key = (i, j) if i < j else (j, i)
                pairs.add(key)
                pair_cos[key] = float(row[j])
    return pairs, pair_cos
