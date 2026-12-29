"""The search engine Qdrant, and the models that turn a text into vectors for it."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from functools import cache
from typing import TYPE_CHECKING

from pipelinedoco.adapters import warehouse

# Imported where they are needed: they are slow, and `doco run` must stay fast.
if TYPE_CHECKING:
    from fastembed import SparseTextEmbedding, TextEmbedding
    from qdrant_client import QdrantClient
    from qdrant_client.models import SparseVector

BATCH_SIZE = 8  # memory grows with it, and a larger one is not faster on a CPU


@cache
def client() -> "QdrantClient":
    from qdrant_client import QdrantClient

    return QdrantClient(
        url=os.environ.get("QDRANT_URL") or "http://localhost:6333",
        api_key=os.environ.get("QDRANT_API_KEY") or None,
        timeout=30,
        check_compatibility=False,  # it would print a warning when nothing answers
    )


@contextmanager
def readable_errors() -> Iterator[None]:
    """The client's own errors share no useful base class, so callers get a RuntimeError."""
    from qdrant_client.common.client_exceptions import QdrantException
    from qdrant_client.http.exceptions import ApiException

    try:
        yield
    except (ApiException, QdrantException) as exc:
        raise RuntimeError(f"Qdrant failed, is it running (`make up`)? {exc}") from exc


def model_name() -> str:
    return os.environ.get("EMBEDDING_MODEL") or "BAAI/bge-small-en-v1.5"


@cache
def _models(name: str) -> "tuple[TextEmbedding, SparseTextEmbedding]":
    from fastembed import SparseTextEmbedding, TextEmbedding

    folder = str(warehouse.REPO / "data/models")
    return TextEmbedding(name, folder), SparseTextEmbedding("Qdrant/bm25", folder)


def embed(texts: list[str], *, query: bool = False) -> "list[tuple[list[float], SparseVector]]":
    """For each text a dense vector for its meaning, and a sparse one for its exact words."""
    from qdrant_client.models import SparseVector

    dense, sparse = _models(model_name())
    meanings = dense.query_embed(texts) if query else dense.embed(texts, BATCH_SIZE)
    words = sparse.query_embed(texts) if query else sparse.embed(texts)
    return [
        (
            meaning.tolist(),
            SparseVector(indices=word.indices.tolist(), values=word.values.tolist()),
        )
        for meaning, word in zip(meanings, words, strict=True)
    ]
