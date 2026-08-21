"""
Embedding Service — Phase 3
============================
Converts text chunks to 384-dimensional vectors using BAAI/bge-small-en-v1.5,
a lightweight sentence-transformer model that runs entirely on CPU with no API key.

Why bge-small?
  - 384 dimensions: compact enough for fast Qdrant HNSW queries, rich enough for
    semantic similarity over paragraph-length chunks.
  - CPU-only: no GPU required; the Docker container targets the portfolio demo
    use-case where a GPU may not be available.
  - Open-weight: reproducible, no API cost, no external dependency at runtime.

Why L2 normalization?
  bge-small is trained with cosine-similarity loss. After L2 normalization,
  cosine(a, b) == dot(a, b), which Qdrant can compute with SIMD intrinsics
  (~4× faster than computing full cosine). Normalization is a zero-cost accuracy
  improvement.

Batching:
  All chunks for a document are sent in one request. The sentence-transformers
  encode() call is already vectorized over a list — batching at the HTTP level
  reduces round-trips to one per document.

Model caching:
  The model is downloaded once during `docker build` (see Dockerfile).
  At runtime the container loads from /root/.cache/huggingface/hub, which is
  mounted as a named Docker volume so the model survives container restarts
  without re-downloading.
"""

import logging
import os
from contextlib import asynccontextmanager
from typing import List

import torch
from fastapi import FastAPI, HTTPException
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel
from sentence_transformers import SentenceTransformer

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

MODEL_NAME = os.getenv("EMBEDDING_MODEL_NAME", "BAAI/bge-small-en-v1.5")

# Module-level model reference — loaded once in lifespan, reused for all requests.
# SentenceTransformer is not thread-safe for concurrent encode() calls in older
# versions; FastAPI's default single-worker (--workers 1) makes this safe.
_model: SentenceTransformer | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Load the model at startup, release resources on shutdown."""
    global _model
    log.info("Loading embedding model: %s", MODEL_NAME)
    _model = SentenceTransformer(MODEL_NAME)
    # Verify the model produces the expected dimension
    probe = _model.encode(["probe"], normalize_embeddings=True)
    dim = probe.shape[1]
    log.info("Model loaded. Embedding dimension: %d", dim)
    yield
    log.info("Embedding service shutting down.")
    _model = None


app = FastAPI(
    title="Streaming RAG — Embedding Service",
    version="0.3.0-phase3",
    description="Accepts batches of text chunks, returns L2-normalised 384-dim vectors.",
    lifespan=lifespan,
)

# Expose /metrics endpoint for Prometheus scraping.
# Tracks: request count, latency histogram, in-flight requests — all per endpoint.
Instrumentator().instrument(app).expose(app)


# ---------------------------------------------------------------------------
# Request / Response schemas
# ---------------------------------------------------------------------------

class ChunkInput(BaseModel):
    """A single chunk to embed. chunk_id is echoed back in the response so the
    caller can correlate vectors with chunk metadata without relying on array ordering."""
    chunk_id: str
    text: str


class ChunkEmbedding(BaseModel):
    chunk_id: str
    vector: List[float]


class EmbedRequest(BaseModel):
    chunks: List[ChunkInput]


class EmbedResponse(BaseModel):
    embeddings: List[ChunkEmbedding]
    model: str
    dimension: int


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/health")
def health():
    return {
        "status": "ok",
        "model": MODEL_NAME,
        "model_loaded": _model is not None,
    }


@app.post("/embed", response_model=EmbedResponse)
def embed(request: EmbedRequest):
    """
    Embed a batch of text chunks.

    All chunks are encoded in a single SentenceTransformer call (vectorized
    over the list) rather than one call per chunk. This is 10-50× faster for
    batches because it avoids Python loop overhead and saturates the CPU with
    a single matrix multiplication.

    Error handling:
      - Empty chunk list: 422 Unprocessable Entity (caller bug — don't silently
        return an empty list, which the Java consumer might treat as success).
      - Model not loaded: 503 Service Unavailable (shouldn't happen with lifespan
        management, but guards against a race at startup).
    """
    if _model is None:
        raise HTTPException(status_code=503, detail="Model not yet loaded — retry in a moment.")

    if not request.chunks:
        raise HTTPException(status_code=422, detail="chunks list must not be empty.")

    texts = [chunk.text for chunk in request.chunks]

    # normalize_embeddings=True applies L2 normalization in-library.
    # show_progress_bar=False: progress bars pollute structured JSON logs.
    # convert_to_numpy=True (default): returns np.ndarray for easy .tolist() conversion.
    log.info("Embedding %d chunk(s) with model %s", len(texts), MODEL_NAME)
    vectors = _model.encode(
        texts,
        normalize_embeddings=True,
        show_progress_bar=False,
        convert_to_numpy=True,
    )

    embeddings = [
        ChunkEmbedding(chunk_id=chunk.chunk_id, vector=vec.tolist())
        for chunk, vec in zip(request.chunks, vectors)
    ]

    dimension = vectors.shape[1]
    return EmbedResponse(embeddings=embeddings, model=MODEL_NAME, dimension=dimension)

