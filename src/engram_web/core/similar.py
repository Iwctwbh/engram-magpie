"""Derived similarity view: trigram Jaccard top-k between node texts.

Purely a projection (decision 0007): computed per snapshot, never stored in
the canonical store, and clearly flagged `derived` for the frontend legend.

P2-2.6 (review §10.6): the lifecycle moved out of hot snapshot work.

- exact all-pairs below EXACT_MAX nodes (bit-identical to the
  pre-2.6 output);
- above that, an inverted gram posting list generates candidate pairs
  and only those get exact Jaccard. The prune is a NECESSARY
  condition, not a heuristic: J = inter / (|a|+|b|-inter) <= inter/|a|
  (because |b| >= inter), so J >= floor requires inter >= floor*|a| —
  candidates sharing fewer grams than floor*|own set| cannot reach the
  floor and are dropped before any Jaccard call. Subquadratic, same
  results;
- results are cached under <derived>/similar/similar.json keyed by
  (algorithm digest, content digest over sorted (id, text)) — finer
  than the state hash the doc suggests: receipts churn state without
  touching texts, and similarity depends on texts only. Steady state
  is one small file read; snapshot refresh never recomputes.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from pathlib import Path

ALGORITHM_VERSION = "trigram-jaccard/2"
EXACT_MAX = 512          # all-pairs below this; posting candidates above
_MAX_EDGES = 160

_WORD = re.compile(r"[0-9a-z\u3040-\u30ff\u3400-\u9fff]+")


def trigrams(text: str) -> set[str]:
    """Character 2/3-grams per token — CJK two-char words must intersect
    longer runs (standard practice); latin keeps whole short tokens too."""
    grams: set[str] = set()
    for token in _WORD.findall(str(text).lower()):
        if len(token) <= 2:
            grams.add(token)
            continue
        for i in range(len(token) - 1):
            grams.add(token[i:i + 2])
            if i + 3 <= len(token):
                grams.add(token[i:i + 3])
    return grams


def jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    inter = len(a & b)
    if not inter:
        return 0.0
    return inter / (len(a) + len(b) - inter)


def _pairs_exact(grams: dict[str, set[str]], ids: list[str], k: int,
                 floor: float):
    for i, a in enumerate(ids):
        for b in ids[i + 1:]:
            s = jaccard(grams[a], grams[b])
            if s < floor:
                continue
            yield a, b, s


def _pairs_posting(grams: dict[str, set[str]], ids: list[str], k: int,
                   floor: float):
    """Candidate pairs via an inverted gram posting list, exact Jaccard
    only on survivors of the necessary-condition prune (see module
    docstring) — same pairs as all-pairs, subquadratic work."""
    postings: dict[str, list[str]] = {}
    for mid in ids:
        for gram in grams[mid]:
            postings.setdefault(gram, []).append(mid)
    shared: dict[str, dict[str, int]] = {}
    for gram, holders in postings.items():
        if len(holders) < 2:
            continue               # a gram held by one node pairs nothing
        for pos, a in enumerate(holders):
            row = shared.setdefault(a, {})
            for b in holders[pos + 1:]:
                row[b] = row.get(b, 0) + 1
    del postings

    for a in ids:
        need = max(1, math.ceil(floor * len(grams[a])))
        for b, count in shared.get(a, {}).items():
            if count < need:
                continue
            s = jaccard(grams[a], grams[b])
            if s >= floor:
                yield a, b, s


def top_k(nodes: list[dict], k: int = 3, floor: float = 0.22,
          exact_max: int = EXACT_MAX) -> list[dict]:
    """Symmetric top-k similar pairs, deterministic, capped for legibility.

    ``exact_max`` forces the posting-candidate path for larger node
    sets (tests pass 0 to exercise it against the exact path)."""
    grams = {n["id"]: trigrams(n["text"]) for n in nodes}
    ids = sorted(grams)
    best: dict[str, list[tuple[float, str]]] = {}
    pairs = (_pairs_exact if len(ids) <= exact_max else _pairs_posting)
    for a, b, s in pairs(grams, ids, k, floor):
        best.setdefault(a, []).append((s, b))
        best.setdefault(b, []).append((s, a))
    seen: set[tuple[str, str]] = set()
    out: list[dict] = []
    for a in sorted(best):
        for s, b in sorted(best[a], key=lambda t: (-t[0], t[1]))[:k]:
            pair = (min(a, b), max(a, b))
            if pair in seen:
                continue
            seen.add(pair)
            out.append({"src": pair[0], "dst": pair[1],
                        "relation": "similar", "sim": round(s, 3),
                        "derived": True})
    out.sort(key=lambda e: (-e["sim"], e["src"], e["dst"]))
    return out[:_MAX_EDGES]


# ------------------------------------------------------------- cache layer

def content_digest(nodes: list[dict]) -> str:
    """Digest over the exact inputs of the similarity view (sorted
    (id, text) of recallable nodes) + the algorithm version. Two
    snapshots with equal digests MUST get equal edges."""
    h = hashlib.sha256()
    h.update(ALGORITHM_VERSION.encode("utf-8"))
    for n in sorted(nodes, key=lambda n: str(n["id"])):
        h.update(str(n["id"]).encode("utf-8"))
        h.update(b"\x00")
        h.update(str(n.get("text", "")).encode("utf-8"))
        h.update(b"\x00")
    return "sha256:" + h.hexdigest()


def cache_path(ledger_dir: str | Path,
               derived_override: str | Path | None = None) -> Path:
    from engram.paths import derived_root as _derived_root

    return _derived_root(ledger_dir, derived_override) / "similar" / "similar.json"


def ensure_edges(nodes: list[dict], ledger_dir: str | Path,
                 derived_override: str | Path | None = None,
                 *, k: int = 3, floor: float = 0.12) -> list[dict]:
    """Cached similarity edges for a snapshot's recallable nodes.

    Cache hit: one file read, zero recomputation (the snapshot refresh
    never waits on pairwise work in steady state). Miss: compute via
    top_k (exact or posting path by size) and publish atomically. A
    corrupt/unreadable cache is just a miss."""
    digest = content_digest(nodes)
    path = cache_path(ledger_dir, derived_override)
    if path.is_file():
        try:
            cached = json.loads(path.read_text(encoding="utf-8"))
            if (isinstance(cached, dict)
                    and cached.get("algorithm") == ALGORITHM_VERSION
                    and cached.get("content_digest") == digest
                    and isinstance(cached.get("edges"), list)):
                return cached["edges"]
        except (OSError, ValueError):
            pass                       # corrupt cache = miss
    edges = top_k(nodes, k=k, floor=floor)
    payload = {"algorithm": ALGORITHM_VERSION,
               "content_digest": digest, "edge_count": len(edges),
               "edges": edges}
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False),
                       encoding="utf-8")
        tmp.replace(path)
    except OSError:
        pass                           # cache write is best-effort
    return edges
