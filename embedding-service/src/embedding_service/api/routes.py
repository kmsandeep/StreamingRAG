"""
FastAPI router — /health and /embed endpoints.

The model is accessed via request.app.state.model_service so there is no
module-level import of ModelService. This keeps the router testable without
loading a real model: tests inject a mock into app.state before the router runs.
"""
import logging

from fastapi import APIRouter, Request

from ..schemas.embed import EmbedRequest, EmbedResponse, ChunkEmbedding
from ..schemas.health import HealthResponse

log = logging.getLogger(__name__)
router = APIRouter()


@router.get("/health", response_model=HealthResponse)
def health(request: Request) -> HealthResponse:
    svc = request.app.state.model_service
    return HealthResponse(
        status="ok",
        model=svc.model_name,
        model_loaded=True,
        dimension=svc.dimension,
    )


@router.post("/embed", response_model=EmbedResponse)
def embed(body: EmbedRequest, request: Request) -> EmbedResponse:
    """
    Embed a batch of text chunks in a single encode() call.

    Processing N chunks in one call is 10-50x faster than N serial calls
    because sentence-transformers vectorises over a list (single matrix
    multiply) and HTTP round-trip overhead is paid only once per document.
    """
    svc = request.app.state.model_service
    texts = [chunk.text for chunk in body.chunks]

    log.info("Embedding %d chunk(s) with model=%s", len(texts), svc.model_name)
    vectors = svc.encode_batch(texts)

    embeddings = [
        ChunkEmbedding(chunkId=chunk.chunkId, vector=vec.tolist())
        for chunk, vec in zip(body.chunks, vectors)
    ]
    return EmbedResponse(
        embeddings=embeddings,
        model=svc.model_name,
        dimension=svc.dimension,
    )
