package org.sandeep.streamingrag.model;

/**
 * Represents a single text chunk produced by the TextChunker.
 *
 * @param chunkId     Unique identifier: "{docId}_{chunkIndex}" (e.g. "doc-001_0").
 *                    Deterministic: the same document always produces the same chunk IDs,
 *                    which makes Qdrant upserts idempotent (same chunk_id → same UUID → overwrite).
 * @param docId       Source document identifier. Stored as a Qdrant payload field so we can
 *                    delete all chunks for a document with a single payload-filter request.
 * @param text        The raw text content of this chunk, as stored in Qdrant for citation retrieval.
 * @param chunkIndex  Zero-based position within the document. Preserves reading order in
 *                    prompt construction (Phase 4 sorts by chunkIndex to reassemble context).
 */
public record Chunk(String chunkId, String docId, String text, int chunkIndex) {}
