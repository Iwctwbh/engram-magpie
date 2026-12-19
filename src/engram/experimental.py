"""Opt-in, disposable signal prototypes. No schema or authority changes."""

import re

import numpy as np

VERSION = "signals/1"


def entities(text):
    """Only explicit identifiers, symbols and paths; no inferred CJK entities."""
    return set(re.findall(r"(?<!\w)[A-Za-z][\w]*(?:[-./:][\w]+)+(?!\w)", text))


def entity_hits(query, texts, allowed):
    wanted = entities(query)
    if not wanted:
        return []
    return sorted(
        (
            (len(wanted & entities(text)) / len(wanted), mid)
            for mid, text in texts.items()
            if mid in allowed and wanted & entities(text)
        ),
        key=lambda pair: (-pair[0], pair[1]),
    )


def graph_hits(center, edges, allowed, hops=2):
    if hops not in (1, 2):
        raise ValueError("graph hops must be 1 or 2")
    if center not in allowed:
        return []
    distances = {center: 0}
    for depth in range(1, hops + 1):
        frontier = {mid for mid, distance in distances.items() if distance == depth - 1}
        for src, dst, relation in sorted(edges):
            if (
                relation in ("related_to", "supports", "part_of")
                and src in frontier
                and src in allowed
                and dst in allowed
                and dst not in distances
            ):
                distances[dst] = depth
    return sorted(
        ((1 / (1 + distance), mid) for mid, distance in distances.items()),
        key=lambda pair: (-pair[0], pair[1]),
    )


def row_hits(query_vector, rows, vectors, allowed, *, fresh=False, budget=16):
    if not fresh:
        return []
    if not 0 <= budget <= 512:
        raise ValueError("invalid row budget")
    q = np.asarray(query_vector, dtype=np.float32)
    q = q / (np.linalg.norm(q) or 1.0)
    candidates = []
    for members in rows:
        if not members or not set(members) <= allowed or not set(members) <= vectors.keys():
            continue
        mean = np.mean([vectors[mid] for mid in members], axis=0)
        score = float(q @ (mean / (np.linalg.norm(mean) or 1.0)))
        candidates.append((score, tuple(sorted(members))))
    selected = set()
    for _, members in sorted(candidates, key=lambda x: (-x[0], x[1]))[:budget]:
        selected.update(members)
    # Node similarity decides expansion order, never clone a row score.
    return sorted(
        (
            (float(q @ (vectors[mid] / (np.linalg.norm(vectors[mid]) or 1.0))), mid)
            for mid in selected
        ),
        key=lambda x: (-x[0], x[1]),
    )[:budget]


def chunk_text(text, tokenizer, detokenizer, *, size=384, overlap=64, max_chunks=32):
    """Token-aware experimental splitting; explicit overflow, never partial tails."""
    if not 1 <= size <= 480 or not 0 <= overlap < size or not 1 <= max_chunks <= 32:
        raise ValueError("invalid chunk policy")
    tokens = tokenizer(text.encode("utf-8"), add_bos=False)
    chunks = []
    for start in range(0, len(tokens), size - overlap):
        if len(chunks) == max_chunks:
            raise ValueError("text exceeds chunk budget")
        chunks.append(detokenizer(tokens[start : start + size]).decode("utf-8", errors="strict"))
        if start + size >= len(tokens):
            break
    return chunks


def maxsim(query_vector, chunks, allowed):
    """Chunks are a caller-owned frozen {parent: [vectors]} instrument."""
    q = np.asarray(query_vector)
    q = q / (np.linalg.norm(q) or 1.0)
    return sorted(
        (
            (max(float(q @ (v / (np.linalg.norm(v) or 1.0))) for v in vs), mid)
            for mid, vs in chunks.items()
            if mid in allowed and len(vs)
        ),
        key=lambda pair: (-pair[0], pair[1]),
    )
