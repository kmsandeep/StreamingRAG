package org.sandeep.streamingrag.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.client.dto.ChunkEmbedding;
import org.sandeep.streamingrag.config.QdrantConfig;
import org.sandeep.streamingrag.model.Chunk;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

import jakarta.annotation.PostConstruct;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Manages vector storage in Qdrant via the REST API.
 *
 * Why REST over the official Qdrant gRPC Java client?
 *   The gRPC client pulls in ~30 additional JARs (grpc-netty, protobuf, etc.).
 *   At the ingestion throughput of this portfolio system (~100 events/s), REST over
 *   HTTP/1.1 with RestTemplate is sufficient and far simpler to debug (curl-friendly).
 *   The trade-off is accepted consciously; the gRPC client would be the right choice
 *   for sustained 1000+ upserts/s where connection multiplexing matters.
 *
 * Collection: "doc-chunks"
 *   Vector size: 384 (bge-small-en-v1.5 output dimension)
 *   Distance: Cosine — matches the similarity metric bge-small was trained with.
 *             After L2 normalization in the embedding service, Cosine == dot-product,
 *             which Qdrant can compute with SIMD intrinsics.
 *
 * Point ID strategy:
 *   UUID.nameUUIDFromBytes(chunkId.getBytes(UTF-8)) produces a type-3 (name-based)
 *   UUID that is deterministic and unique per chunk_id string. This means:
 *   - Re-processing the same chunk produces the same UUID → Qdrant upsert overwrites
 *     in place, no duplicates accumulate (idempotent).
 *   - The UUID is purely an index key; the original chunk_id is also stored in the
 *     payload for human-readable citation output in Phase 4.
 *
 * Payload fields stored per point:
 *   doc_id, chunk_id, chunk_index, source, text
 *   These are used for:
 *   - Filter-delete by doc_id (UPDATE / DELETE events)
 *   - Citation output in Phase 4 query responses
 *   - Debug inspection via Qdrant UI / REST
 */
@Slf4j
@Service
public class QdrantService {

    private static final int VECTOR_SIZE = 384;
    private static final String DISTANCE = "Cosine";

    private final RestTemplate restTemplate;
    private final QdrantConfig qdrantConfig;
    private final ObjectMapper objectMapper;

    public QdrantService(RestTemplate restTemplate, QdrantConfig qdrantConfig, ObjectMapper objectMapper) {
        this.restTemplate = restTemplate;
        this.qdrantConfig = qdrantConfig;
        this.objectMapper = objectMapper;
    }

    /**
     * Ensures the doc-chunks collection exists on startup.
     * Idempotent: if the collection already exists, the PUT is a no-op.
     * Called by Spring after bean construction — no manual call needed.
     */
    @PostConstruct
    public void createCollectionIfAbsent() {
        String url = qdrantConfig.getBaseUrl() + "/collections/" + qdrantConfig.getCollection();
        try {
            restTemplate.getForEntity(url, Map.class);
            log.info("[QDRANT] Collection '{}' already exists.", qdrantConfig.getCollection());
        } catch (HttpClientErrorException.NotFound e) {
            createCollection(url);
        } catch (Exception e) {
            // Qdrant may not be reachable yet (race at startup). Log and continue —
            // the first upsert will fail with a clear error if the collection is still absent.
            log.warn("[QDRANT] Could not verify collection at startup: {}", e.getMessage());
        }
    }

    private void createCollection(String url) {
        String body = """
                {
                  "vectors": {
                    "size": %d,
                    "distance": "%s"
                  }
                }
                """.formatted(VECTOR_SIZE, DISTANCE);
        restTemplate.exchange(url, HttpMethod.PUT, jsonEntity(body), Map.class);
        log.info("[QDRANT] Created collection '{}' (size={}, distance={}).",
                qdrantConfig.getCollection(), VECTOR_SIZE, DISTANCE);
    }

    /**
     * Upserts a batch of chunk vectors into Qdrant.
     *
     * wait=true: the request blocks until the upsert is applied to the index,
     * not just written to the WAL. This ensures the chunks are immediately
     * queryable after the method returns (important for the Phase 5 freshness demo).
     *
     * @param chunks   the original chunks (for doc_id, chunk_index, source, text payload)
     * @param embeddings the vectors returned by the embedding service
     * @param source   the document source field (stored in payload for citations)
     */
    public void upsertChunks(List<Chunk> chunks, List<ChunkEmbedding> embeddings, String source) {
        if (chunks.isEmpty()) return;

        // Build a lookup map: chunk_id → vector
        var vectorMap = new HashMap<String, List<Float>>();
        for (ChunkEmbedding e : embeddings) {
            vectorMap.put(e.chunkId(), e.vector());
        }

        // Qdrant batch format: parallel arrays of ids / vectors / payloads.
        // This matches the PointsBatch schema that Qdrant v1.x deserializes correctly.
        // Sending {"points":[...]} triggers a PointsList parse which requires an `ids`
        // field at a different nesting level and causes a 400 "missing field `ids`" error.
        var ids = new ArrayList<String>();
        var vectors = new ArrayList<List<Float>>();
        var payloads = new ArrayList<Map<String, Object>>();

        for (Chunk c : chunks) {
            if (!vectorMap.containsKey(c.chunkId())) continue;
            // Deterministic UUID: same chunk_id → same UUID → idempotent upsert
            ids.add(UUID.nameUUIDFromBytes(c.chunkId().getBytes(StandardCharsets.UTF_8)).toString());
            vectors.add(vectorMap.get(c.chunkId()));
            payloads.add(Map.of(
                    "doc_id", c.docId(),
                    "chunk_id", c.chunkId(),
                    "chunk_index", c.chunkIndex(),
                    "source", source,
                    "text", c.text()
            ));
        }

        String url = qdrantConfig.getBaseUrl()
                + "/collections/" + qdrantConfig.getCollection()
                + "/points?wait=true";

        try {
            String idsJson      = objectMapper.writeValueAsString(ids);
            String vectorsJson  = objectMapper.writeValueAsString(vectors);
            String payloadsJson = objectMapper.writeValueAsString(payloads);
            String body = """
                    {
                      "batch": {
                        "ids":      %s,
                        "vectors":  %s,
                        "payloads": %s
                      }
                    }
                    """.formatted(idsJson, vectorsJson, payloadsJson);
            log.info("Request: {}, {}", url, body);
            ResponseEntity<Map> response =
                    restTemplate.exchange(url, HttpMethod.PUT, jsonEntity(body), Map.class);
            if (!response.getStatusCode().is2xxSuccessful()) {
                throw new RuntimeException(
                        "Qdrant upsert failed with status " + response.getStatusCode());
            }
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize upsert payload", e);
        }
        log.info("[QDRANT] Upserted {} point(s) to collection '{}'.",
                ids.size(), qdrantConfig.getCollection());
    }

    /**
     * Deletes all points belonging to a document using a payload filter.
     *
     * Why payload filter instead of storing point IDs?
     *   Storing {doc_id → list of point UUIDs} in Redis would require an extra
     *   Redis GET on every UPDATE/DELETE. The payload filter approach is simpler:
     *   Qdrant scans the payload index for doc_id == value and deletes all matches
     *   in one request, even if the chunk count changed between versions.
     *
     * This method is called:
     *   - Before re-embedding on UPDATE (chunk boundaries may have shifted)
     *   - On DELETE (remove all associated vectors)
     */
    public void deleteByDocId(String docId) {
        String url = qdrantConfig.getBaseUrl()
                + "/collections/" + qdrantConfig.getCollection()
                + "/points/delete?wait=true";

        try {
            // objectMapper.writeValueAsString escapes the value, preventing JSON injection
            String docIdJson = objectMapper.writeValueAsString(docId);
            String body = """
                    {
                      "filter": {
                        "must": [
                          {
                            "key": "doc_id",
                            "match": { "value": %s }
                          }
                        ]
                      }
                    }
                    """.formatted(docIdJson);
            ResponseEntity<Map> response = restTemplate.postForEntity(url, jsonEntity(body), Map.class);
            if (!response.getStatusCode().is2xxSuccessful()) {
                throw new RuntimeException(
                        "Qdrant delete failed for doc_id=" + docId + " status=" + response.getStatusCode());
            }
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize delete filter for doc_id=" + docId, e);
        }
        log.info("[QDRANT] Deleted all points for doc_id='{}' from collection '{}'.",
                docId, qdrantConfig.getCollection());
    }


    /**
     * Searches for the top-k most similar vectors to the given query vector.
     *
     * POST /collections/{name}/points/search
     *   vector:       the query embedding (same dimension as stored vectors)
     *   limit:        max number of results to return
     *   with_payload: true — we need doc_id, chunk_id, text for the LLM prompt
     *
     * Why score_threshold is not set here?
     *   Minimum score filtering is handled in QueryService — keeping the threshold
     *   configurable at the service layer (not baked into the Qdrant call) makes it
     *   easy to tune without changing client code.
     *
     * @param queryVector L2-normalised embedding of the question
     * @param topK        number of results to retrieve (typically 5)
     * @return list of scored points, ordered by score descending (Qdrant default)
     */
    @SuppressWarnings("unchecked")
    public List<org.sandeep.streamingrag.model.ScoredPoint> searchByVector(
            List<Float> queryVector, int topK) {

        String url = qdrantConfig.getBaseUrl()
                + "/collections/" + qdrantConfig.getCollection()
                + "/points/search";

        try {
            String vectorJson   = objectMapper.writeValueAsString(queryVector);
            String body = """
                    {
                      "vector":       %s,
                      "limit":        %d,
                      "with_payload": true
                    }
                    """.formatted(vectorJson, topK);

            ResponseEntity<Map> response =
                    restTemplate.exchange(url, HttpMethod.POST, jsonEntity(body), Map.class);

            if (!response.getStatusCode().is2xxSuccessful() || response.getBody() == null) {
                throw new RuntimeException(
                        "Qdrant search failed with status " + response.getStatusCode());
            }

            List<Map<String, Object>> hits =
                    (List<Map<String, Object>>) response.getBody().get("result");

            if (hits == null || hits.isEmpty()) {
                log.debug("[QDRANT] Search returned 0 results for top-k={}", topK);
                return java.util.Collections.emptyList();
            }

            List<org.sandeep.streamingrag.model.ScoredPoint> results = new java.util.ArrayList<>();
            for (Map<String, Object> hit : hits) {
                Map<String, Object> payload = (Map<String, Object>) hit.get("payload");
                if (payload == null) continue;

                float score = ((Number) hit.get("score")).floatValue();
                results.add(new org.sandeep.streamingrag.model.ScoredPoint(
                        (String) payload.get("doc_id"),
                        (String) payload.get("chunk_id"),
                        payload.get("chunk_index") instanceof Number n ? n.intValue() : 0,
                        (String) payload.getOrDefault("source", ""),
                        (String) payload.getOrDefault("text", ""),
                        score
                ));
            }

            log.info("[QDRANT] Search returned {} result(s), top score={}",
                    results.size(), results.isEmpty() ? 0 : results.get(0).score());
            return results;

        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize search vector", e);
        }
    }
    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private HttpEntity<String> jsonEntity(String body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(body, headers);
    }
}

