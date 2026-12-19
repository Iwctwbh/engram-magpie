"""Query-focused, verbatim sentence extracts; never generate new claims.

``None`` means there is no lexical anchor and the generic summary may be
used. An empty string means the anchored context cannot safely fit: the
caller must use a reference, never a clipped affirmative prefix.
"""
from __future__ import annotations

import re

from .analysis import RetrievalConfig, analyze

VERSION = "query-sentence-extract/1"
# Keep semicolon clauses together: their second half often qualifies the first.
_SENTENCES = re.compile(r"(?<=[。！？!?])\s*|(?<=[.])(?:\s+|$)")
_QUALIFIER = re.compile(
    r"(?i)\b(?:if|when|unless|except|only|not|never|cannot|without|but|however)\b"
    r"|不|未|没|仅|只|条件|前提|除|但|禁止|限于|否则")
_REFERENCE = re.compile(r"(?i)^(?:it\b|this\b|that\b|these\b|they\b|这|其|上述|因此)")


def prepare_excerpt_query(query: str) -> tuple[str, tuple[str, ...]]:
    """Immutable query analysis shared by cards in one packaging attempt."""
    q = " ".join(str(query or "").split()).casefold()
    terms = analyze(q[:4096], RetrievalConfig(strategy="trigram-or"))["terms"] if q else ()
    return q, tuple(terms)


def query_excerpt(text: str, query: str, *, cap_tokens: int, counter,
                  _prepared: tuple[str, tuple[str, ...]] | None = None) -> str | None:
    """Keep the best lexical sentence and adjacent qualifiers intact.

    This bounded local context is deliberately conservative, not a claim
    of general semantic equivalence. Overlong sentences or qualifying
    context return a reference signal; full details remain available by ID.
    ``_prepared`` is package-local analysis of the same query, never a
    cross-query cache. Standalone callers retain the original call contract.
    """
    flat = " ".join(str(text or "").split())
    if not flat:
        return None
    q, terms = _prepared if _prepared is not None else prepare_excerpt_query(query)
    if not q:
        return None
    sentences = [part for part in _SENTENCES.split(flat) if part]
    scores = [(int(q in part.casefold()) * (len(terms) + 1)
               + sum(term in part.casefold() for term in terms))
              for part in sentences]
    if not any(scores):
        return None
    if counter(flat) <= cap_tokens:
        return flat
    anchor = max(range(len(scores)), key=lambda i: scores[i])
    start = end = anchor
    while start and (_QUALIFIER.search(sentences[start - 1])
                     or _REFERENCE.search(sentences[start - 1])
                     or _REFERENCE.search(sentences[start])):
        start -= 1
    while end + 1 < len(sentences) and (
            _QUALIFIER.search(sentences[end + 1])
            or _REFERENCE.search(sentences[end + 1])):
        end += 1
    extract = " ".join(sentences[start:end + 1])
    return extract if counter(extract) <= cap_tokens else ""
