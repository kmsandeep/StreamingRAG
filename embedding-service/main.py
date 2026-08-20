"""
Embedding Service — Phase 1 Placeholder
=======================================
Fully implemented in Phase 3.

Phase 1 role: satisfy Docker health checks and document the API contract
so the service is wired into the topology from day one.

Phase 3 will replace the /embed stub with real logic:
  - EMBEDDING_MODEL=bge-small  → sentence-transformers (local, free, 384-dim)
  - EMBEDDING_MODEL=openai     → text-embedding-3-small (1536-dim, requires key)
  - EMBEDDING_MODEL=anthropic  → voyage-2 via Anthropic API (1024-dim, requires key)
"""

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import List

app = FastAPI(
    title="Streaming RAG — Embedding Service",
    version="0.1.0-phase1",
    description="Accepts text chunks, returns embedding vectors. Phase 1: placeholder."
)


class EmbedRequest(BaseModel):
    texts: List[str]
    model: str = "bge-small"   # "bge-small" | "openai" | "anthropic"


class EmbedResponse(BaseModel):
    embeddings: List[List[float]]
    model: str
    dimensions: int


@app.get("/health")
def health():
    return {
        "status": "ok",
        "phase": 1,
        "note": "Placeholder — real embedding logic arriving in Phase 3"
    }


@app.post("/embed", response_model=EmbedResponse)
def embed(request: EmbedRequest):
    """
    Phase 3 will implement this endpoint.
    Returns 501 so callers can detect that the service is reachable
    but not yet functional — better signal than a silent wrong answer.
    """
    raise HTTPException(
        status_code=501,
        detail=(
            f"Embedding not yet implemented (Phase 3). "
            f"Received {len(request.texts)} text(s), model='{request.model}'."
        )
    )
