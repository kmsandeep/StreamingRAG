package org.sandeep.streamingrag.model;

/**
 * A Qdrant search result: a vector point with its similarity score
 * and the payload fields stored at upsert time.
 *
 * Used by:
 *   - QdrantService.searchByVector() — populates from the Qdrant search response
 *   - PromptBuilder.build()          — constructs numbered context blocks
 *   - QueryService                   — assembles the sources list in QueryResponse
 */
public record ScoredPoint(
        String docId,
        String chunkId,
        int    chunkIndex,
        String source,
        String text,
        float  score
) {}
