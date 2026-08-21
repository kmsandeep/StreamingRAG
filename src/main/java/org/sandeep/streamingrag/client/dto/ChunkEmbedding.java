package org.sandeep.streamingrag.client.dto;

import java.util.List;

/**
 * One embedded chunk returned by the embedding service.
 * vector length == dimension (384 for bge-small).
 */
public record ChunkEmbedding(String chunkId, List<Float> vector) {}
