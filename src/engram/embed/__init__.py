"""Embedding instruments and the vector cache — package facade.

Canonical homes: ``backends`` (providers + protocol), ``cache`` (npz/manifest
validity + ensure_index), ``index`` (queryable EmbeddingIndex),
``similarity`` (dream-side cosine math). This module re-exports the legacy
``engram.embed`` surface.
"""
from ..fingerprints import PREPROCESS_VERSION, content_hash
from .backends import (
    DEFAULT_BACKEND,
    INPUT_CONTRACT,
    AgentBackend,
    ApiBackend,
    EmbeddingProvider,
    InputTooLong,
    Qwen3Backend,
    backend_name,
    query_provider,
)
from .cache import ensure_index, load_index
from .index import EmbeddingIndex
from .similarity import CosineTable, cosine_matrix, topk_neighbor_pairs, unit_rows

__all__ = [
    "DEFAULT_BACKEND",
    "INPUT_CONTRACT",
    "PREPROCESS_VERSION",
    "AgentBackend",
    "ApiBackend",
    "CosineTable",
    "EmbeddingIndex",
    "EmbeddingProvider",
    "InputTooLong",
    "Qwen3Backend",
    "backend_name",
    "content_hash",
    "cosine_matrix",
    "ensure_index",
    "load_index",
    "query_provider",
    "topk_neighbor_pairs",
    "unit_rows",
]
