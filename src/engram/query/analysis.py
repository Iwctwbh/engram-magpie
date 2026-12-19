"""Versioned, bounded query analysis and opt-in retrieval experiments."""
from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import asdict, dataclass
from itertools import islice

VERSION = "query-analysis/1"
STRATEGIES = ("phrase", "trigram-or", "jieba-or")
MAX_CANDIDATES = 512
_RUNS = re.compile(r"[a-z0-9_]+|[\u3040-\u30ff\u3400-\u9fff]+", re.IGNORECASE)


@dataclass(frozen=True)
class RetrievalConfig:
    strategy: str = "phrase"
    relative_floor: float = 0.0
    overfetch: int = 1
    fts_limit: int = 64
    exact_limit: int = 8
    fusion_limit: int = 0  # no additional cap within bounded provider pools
    max_query_chars: int = 4096
    max_terms: int = 32
    validity_mode: str = "all"
    family_cap: bool = False

    def __post_init__(self):
        if type(self.family_cap) is not bool:
            raise ValueError('family_cap must be boolean')
        if self.validity_mode not in ('all', 'at'):
            raise ValueError('validity_mode must be all or at')
        if self.strategy not in STRATEGIES:
            raise ValueError("unknown query strategy")
        if not isinstance(self.relative_floor, (int, float)) or \
                not math.isfinite(self.relative_floor) or not 0 <= self.relative_floor <= 1:
            raise ValueError("relative_floor must be finite and in [0,1]")
        for name, low, high in (("overfetch", 1, 4), ("fts_limit", 0, MAX_CANDIDATES),
                                ("exact_limit", 0, MAX_CANDIDATES),
                                ("fusion_limit", 0, MAX_CANDIDATES),
                                ("max_query_chars", 1, 4096), ("max_terms", 1, 32)):
            value = getattr(self, name)
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f"{name} must be an integer in [{low},{high}]")

    def budgets(self, limit: int) -> dict[str, int]:
        if type(limit) is not int or limit < 0:
            raise ValueError("limit must be a nonnegative integer (0 means all lexical hits)")
        return {"exact": self.exact_limit,
                "fts": min(MAX_CANDIDATES, max(self.fts_limit, limit * self.overfetch))
                if self.overfetch > 1 and self.fts_limit else self.fts_limit,
                # Preserve limit=0's existing offline-vector convention.
                "vector": min(MAX_CANDIDATES, limit * self.overfetch)}

    def metadata(self) -> dict:
        values = {"version": VERSION, **asdict(self)}
        # Local digest on purpose, NOT domain.codec.content_sha256: this byte
        # format (default separators, allow_nan=False) is what traces and eval
        # reports already record (retrieval.py params["retrieval_config"]) —
        # switching encodings would silently re-key every persisted digest.
        return {**values, "digest": hashlib.sha256(json.dumps(values, sort_keys=True,
                                                             allow_nan=False).encode()).hexdigest()}


def quote_phrase(text: str) -> str:
    return '"' + text.replace('"', '""') + '"'


def like_literal(text: str) -> str:
    return "%" + text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


def analyze(query: str, config: RetrievalConfig, tokenizer_hook=None) -> dict:
    q = query.strip()
    if len(q) > config.max_query_chars:
        raise ValueError(f"query exceeds {config.max_query_chars} characters")
    result = {"version": VERSION, "strategy": config.strategy, "terms": [],
              "terms_truncated": False, "tokenizer": None, "degraded_reason": None}
    if config.strategy == "phrase" or not q:
        return result
    tokens = []
    if config.strategy == "jieba-or":
        try:
            if tokenizer_hook is None:
                raise ValueError("no tokenizer hook")
            raw, identity = tokenizer_hook(q)
            if not isinstance(identity, dict) or not identity.get("dictionary_digest"):
                raise ValueError("tokenizer must declare its dictionary identity")
            # Metadata stays bounded, serializable and owned by the engine.
            identity = {k: identity[k] for k in ("name", "version", "hmm", "dictionary_digest")}
            if len(json.dumps(identity, allow_nan=False)) > 1024:
                raise ValueError("tokenizer identity too large")
            result["tokenizer"] = identity
            for token in islice(raw, config.max_query_chars + 1):
                tokens.extend(_RUNS.findall(token.casefold()))
        except Exception:  # noqa: BLE001 — optional instrument failures retain literal recall
            result["degraded_reason"] = "jieba unavailable; retained literal phrase strategy"
            return result
    else:
        for token in _RUNS.findall(q.casefold()):
            # Keep identifiers/Latin words intact; CJK uses character grams.
            if re.fullmatch(r"[a-z0-9_]+", token) or len(token) < 3:
                tokens.append(token)
            else:
                tokens.extend(token[i:i + 3] for i in range(len(token) - 2))
    tokens = list(dict.fromkeys(tokens))
    result["terms"] = tokens[:config.max_terms]
    result["terms_truncated"] = len(tokens) > config.max_terms
    return result
