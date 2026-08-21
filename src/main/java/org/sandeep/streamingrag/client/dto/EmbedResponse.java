package org.sandeep.streamingrag.client.dto;

import java.util.List;

/** Response from the embedding service for a batch embed call. */
public record EmbedResponse(List<ChunkEmbedding> embeddings, String model, int dimension) {}
