package org.sandeep.streamingrag.api;

/**
 * A single citation returned alongside the answer.
 * Corresponds to one Qdrant search result that contributed to the LLM prompt.
 */
public record QuerySource(
        String docId,
        String chunkId,
        String source,
        float  score
) {}
