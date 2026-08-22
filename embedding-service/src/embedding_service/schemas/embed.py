"""
Request and response schemas for the /embed endpoint.

chunkId is echoed back in ChunkEmbedding so the Java caller can correlate
vectors with chunk metadata by ID rather than by array index position.
This is safer: if the service ever batches internally, order is preserved
through IDs not positions.
"""
from typing import List
from pydantic import BaseModel, field_validator


class ChunkInput(BaseModel):
    chunkId: str
    text: str


class ChunkEmbedding(BaseModel):
    chunkId: str
    vector: List[float]


class EmbedRequest(BaseModel):
    chunks: List[ChunkInput]

    @field_validator("chunks")
    @classmethod
    def chunks_not_empty(cls, v: List[ChunkInput]) -> List[ChunkInput]:
        if not v:
            raise ValueError("chunks list must not be empty")
        return v


class EmbedResponse(BaseModel):
    embeddings: List[ChunkEmbedding]
    model: str
    dimension: int
