package org.sandeep.streamingrag.service;

import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.model.Chunk;
import org.sandeep.streamingrag.model.DocEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Splits document content into overlapping text chunks for embedding.
 *
 * Token approximation:
 *   We use a character-count proxy (4 chars ≈ 1 token for English prose — OpenAI's
 *   rule of thumb). This avoids a tokenizer dependency and is accurate enough for
 *   chunking purposes: the embedding model accepts up to 512 tokens; our ~500-token
 *   target (2000 chars) gives a comfortable margin.
 *
 * Word-boundary awareness:
 *   Rather than cutting at an exact character position (which would split mid-word),
 *   we search backward from the cut point for the nearest whitespace. This ensures
 *   every chunk starts and ends on a complete word, improving embedding quality.
 *
 * Overlap rationale:
 *   50-token overlap (200 chars) ensures that information near a chunk boundary is
 *   represented in two consecutive chunks. Without overlap, a sentence that straddles
 *   a boundary would be split, reducing retrieval recall for queries targeting that
 *   sentence. Trade-off: increases total vector count by ~10% for average documents.
 *
 * Chunk ID format: "{docId}_{chunkIndex}" (e.g., "doc-001_0", "doc-001_1").
 *   Deterministic: same document always produces the same IDs.
 *   Combined with UUID.nameUUIDFromBytes in QdrantService, this makes Qdrant upserts
 *   idempotent — re-processing the same doc_id overwrites the same Qdrant points.
 */
@Slf4j
@Service
public class TextChunker {

    // 4 chars ≈ 1 token for English prose.
    // Configurable so tests can exercise multi-chunk behaviour with tiny inputs.
    @Value("${chunker.chunk-size-chars:2000}")
    private int chunkSizeChars;

    @Value("${chunker.overlap-chars:200}")
    private int overlapChars;

    /**
     * Splits the event's content into chunks.
     *
     * @return ordered list of chunks (chunkIndex 0, 1, …). Returns an empty list
     *         if content is null, blank, or empty (DELETE events, corrupt payloads).
     */
    public List<Chunk> chunk(DocEvent event) {
        String content = event.content();
        if (content == null || content.isBlank()) {
            return Collections.emptyList();
        }
        return splitIntoChunks(event.docId(), content.strip());
    }

    // -------------------------------------------------------------------------
    // Internal chunking logic
    // -------------------------------------------------------------------------

    private List<Chunk> splitIntoChunks(String docId, String text) {
        List<Chunk> chunks = new ArrayList<>();
        int start = 0;
        int chunkIndex = 0;

        while (start < text.length()) {
            int end = Math.min(start + chunkSizeChars, text.length());

            // Snap to word boundary: search backward from end for the last whitespace.
            // Only snap if we're not already at the end of the text and the next character
            // is not whitespace (i.e., we cut mid-word).
            if (end < text.length() && !Character.isWhitespace(text.charAt(end))) {
                int wordBoundary = end;
                while (wordBoundary > start && !Character.isWhitespace(text.charAt(wordBoundary - 1))) {
                    wordBoundary--;
                }
                // If we found a whitespace before reaching start, use it.
                // Otherwise (one giant word — degenerate input), keep the hard cut.
                if (wordBoundary > start) {
                    end = wordBoundary;
                }
            }

            String chunkText = text.substring(start, end).strip();
            if (!chunkText.isBlank()) {
                String chunkId = docId + "_" + chunkIndex;
                chunks.add(new Chunk(chunkId, docId, chunkText, chunkIndex));
                chunkIndex++;
            }

            // If we consumed to the end of the text, we're done.
            if (end >= text.length()) {
                break;
            }

            // Advance start, stepping back by overlapChars so the next chunk
            // re-reads the last ~50 tokens of the current chunk.
            // Guard: nextStart must always be strictly greater than start to prevent
            // an infinite loop when the chunk is shorter than the overlap window.
            int nextStart = Math.max(end - overlapChars, start + 1);
            start = nextStart;
        }

        log.debug("[CHUNKER] doc_id={} → {} chunk(s) (chunkSize={} chars, overlap={} chars)",
                docId, chunks.size(), chunkSizeChars, overlapChars);

        return chunks;
    }
}
