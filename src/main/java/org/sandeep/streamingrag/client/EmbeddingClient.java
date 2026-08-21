package org.sandeep.streamingrag.client;

import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.client.dto.EmbedRequest;
import org.sandeep.streamingrag.client.dto.EmbedResponse;
import org.sandeep.streamingrag.exception.EmbeddingServiceException;
import org.sandeep.streamingrag.model.Chunk;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

import java.util.List;

import static org.sandeep.streamingrag.client.dto.ChunkInput.*;

/**
 * HTTP client for the Python embedding service.
 *
 * Sends all chunks for a document in a single POST /embed request (one batch per document).
 * This is more efficient than one HTTP call per chunk because:
 *   1. The sentence-transformers encode() call is vectorized — processing N chunks in
 *      one call is 10-50× faster than N serial calls for the same total text.
 *   2. HTTP round-trip overhead (TCP + JSON serialization) is paid only once per document.
 *
 * Error handling contract:
 *   Any HTTP or network error throws EmbeddingServiceException (unchecked), which
 *   propagates to IngestionService → DefaultErrorHandler → 3 retries → DLQ.
 *   We intentionally do NOT catch and swallow errors here — silent failures would
 *   result in missing vectors in Qdrant with no operator alert.
 */
@Slf4j
@Component
public class EmbeddingClient {

    private final RestTemplate restTemplate;
    private final String embedUrl;

    public EmbeddingClient(
            RestTemplate restTemplate,
            @Value("${embedding.service.url}") String baseUrl) {
        this.restTemplate = restTemplate;
        this.embedUrl = baseUrl + "/embed";
    }

    /**
     * Embeds all chunks for a document in a single batch request.
     *
     * @param chunks the chunks to embed (must not be empty)
     * @return the response containing vectors indexed by chunk_id
     * @throws EmbeddingServiceException if the HTTP call fails or returns non-2xx
     */
    public EmbedResponse embed(List<Chunk> chunks) {
        var request = new EmbedRequest(
                chunks.stream()
                        .map(c -> new org.sandeep.streamingrag.client.dto.ChunkInput(c.chunkId(), c.text()))
                        .toList()
        );

        log.debug("[EMBED] Sending {} chunk(s) to {}", chunks.size(), embedUrl);

        try {
            ResponseEntity<EmbedResponse> response =
                    restTemplate.postForEntity(embedUrl, request, EmbedResponse.class);

            if (!response.getStatusCode().is2xxSuccessful() || response.getBody() == null) {
                throw new EmbeddingServiceException(
                        "Embedding service returned status " + response.getStatusCode());
            }

            EmbedResponse body = response.getBody();
            log.debug("[EMBED] Received {} vector(s), model={}, dim={}",
                    body.embeddings().size(), body.model(), body.dimension());
            return body;

        } catch (RestClientException ex) {
            throw new EmbeddingServiceException(
                    "Embedding service call failed: " + ex.getMessage(), ex);
        }
    }
}
