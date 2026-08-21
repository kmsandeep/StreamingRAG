package org.sandeep.streamingrag.client.dto;

/**
 * One chunk sent to the embedding service.
 * chunk_id is echoed back in the response so we can correlate
 * vectors with chunk metadata without relying on array position.
 */
public record ChunkInput(String chunkId, String text) {}
