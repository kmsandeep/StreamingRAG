package org.sandeep.streamingrag.service;

import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.client.dto.ChunkEmbedding;
import org.sandeep.streamingrag.config.QdrantConfig;
import org.sandeep.streamingrag.model.Chunk;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

import jakarta.annotation.PostConstruct;
import java.nio.charset.StandardCharsets;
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

    public QdrantService(RestTemplate restTemplate, QdrantConfig qdrantConfig) {
        this.restTemplate = restTemplate;
        this.qdrantConfig = qdrantConfig;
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
        Map<String, Object> body = Map.of(
                "vectors", Map.of(
                        "size", VECTOR_SIZE,
                        "distance", DISTANCE
                )
        );
        restTemplate.put(url, body);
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

        List<Map<String, Object>> points = buildPoints(chunks, embeddings, source);

        String url = qdrantConfig.getBaseUrl()
                + "/collections/" + qdrantConfig.getCollection()
                + "/points?wait=true";

        Map<String, Object> body = Map.of("points", points);
        ResponseEntity<Map> response = restTemplate.postForEntity(url, body, Map.class);

        if (!response.getStatusCode().is2xxSuccessful()) {
            throw new RuntimeException(
                    "Qdrant upsert failed with status " + response.getStatusCode());
        }
        log.info("[QDRANT] Upserted {} point(s) to collection '{}'.",
                points.size(), qdrantConfig.getCollection());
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

        Map<String, Object> body = Map.of(
                "filter", Map.of(
                        "must", List.of(
                                Map.of("key", "doc_id", "match", Map.of("value", docId))
                        )
                )
        );

        ResponseEntity<Map> response = restTemplate.postForEntity(url, body, Map.class);
        if (!response.getStatusCode().is2xxSuccessful()) {
            throw new RuntimeException(
                    "Qdrant delete failed for doc_id=" + docId + " status=" + response.getStatusCode());
        }
        log.info("[QDRANT] Deleted all points for doc_id='{}' from collection '{}'.",
                docId, qdrantConfig.getCollection());
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private List<Map<String, Object>> buildPoints(
            List<Chunk> chunks, List<ChunkEmbedding> embeddings, String source) {

        // Build a lookup map: chunk_id → vector (EmbedResponse preserves order,
        // but using a map is safer if the embedding service ever reorders results).
        var vectorMap = new java.util.HashMap<String, List<Float>>();
        for (ChunkEmbedding e : embeddings) {
            vectorMap.put(e.chunkId(), e.vector());
        }

        return chunks.stream()
                .filter(c -> vectorMap.containsKey(c.chunkId()))
                .map(c -> Map.<String, Object>of(
                        // Deterministic UUID: same chunk_id → same UUID → idempotent upsert
                        "id", UUID.nameUUIDFromBytes(c.chunkId().getBytes(StandardCharsets.UTF_8)).toString(),
                        "vector", vectorMap.get(c.chunkId()),
                        "payload", Map.of(
                                "doc_id", c.docId(),
                                "chunk_id", c.chunkId(),
                                "chunk_index", c.chunkIndex(),
                                "source", source,
                                "text", c.text()
                        )
                ))
                .toList();
    }
}
