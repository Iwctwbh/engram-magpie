"""Optional lexical instruments outside the pure query layer."""
from __future__ import annotations

import hashlib
from functools import lru_cache
from pathlib import Path


@lru_cache(maxsize=1)
def _jieba():
    import jieba

    # Isolated dictionary instance; no mutation through jieba.dt.
    path = Path(jieba.__file__).with_name("dict.txt")
    tokenizer = jieba.Tokenizer(str(path))
    tokenizer.initialize()
    identity = {"name": "jieba", "version": jieba.__version__, "hmm": False,
                "dictionary_digest": hashlib.sha256(path.read_bytes()).hexdigest()}
    return tokenizer, identity


def jieba_terms(query: str):
    tokenizer, identity = _jieba()
    return tokenizer.cut(query, HMM=False), dict(identity)


def query_tokenizer(strategy: str):
    """Return a lazy hook; missing/inoperable extras degrade in query analysis."""
    return jieba_terms if strategy == "jieba-or" else None
