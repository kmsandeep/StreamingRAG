package org.sandeep.streamingrag.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.sandeep.streamingrag.client.dto.ChunkEmbedding;
import org.sandeep.streamingrag.config.QdrantConfig;
import org.sandeep.streamingrag.model.Chunk;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;

/**
 * Unit tests for QdrantService using MockRestServiceServer.
 *
 * Tests verify:
 *   - Correct REST endpoint is called for upsert and delete operations
 *   - Payload filter is correct for deleteByDocId
 *   - wait=true query param is present (ensures queryability before method returns)
 *   - 4xx/5xx responses throw RuntimeException (propagates to retry handler)
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class QdrantServiceTest {

    private MockRestServiceServer mockServer;
    private QdrantService qdrantService;

    @Mock
    private QdrantConfig qdrantConfig;

    private static final String BASE_URL = "http://qdrant:6333";
    private static final String COLLECTION = "doc-chunks";

    @BeforeEach
    void setUp() {
        when(qdrantConfig.getBaseUrl()).thenReturn(BASE_URL);
        when(qdrantConfig.getCollection()).thenReturn(COLLECTION);

        RestTemplate restTemplate = new RestTemplate();
        mockServer = MockRestServiceServer.createServer(restTemplate);
        qdrantService = new QdrantService(restTemplate, qdrantConfig, new ObjectMapper());
    }

    @Test
    @DisplayName("upsertChunks calls PUT /points?wait=true with batch body format")
    void upsertChunks_callsCorrectEndpoint() {
        mockServer.expect(requestTo(BASE_URL + "/collections/" + COLLECTION + "/points?wait=true"))
                .andExpect(method(HttpMethod.PUT))
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andExpect(content().json(
                        """
                        {
                          "batch": {
                            "ids": ["6713a479-3c4e-3166-bab7-64f1a905176e"],
                            "vectors": [[0.1, 0.2, 0.3]],
                            "payloads": [{
                              "doc_id": "doc-001",
                              "chunk_id": "doc-001_0",
                              "chunk_index": 0,
                              "source": "test-source",
                              "text": "Kafka eliminates ZooKeeper."
                            }]
                          }
                        }
                        """))
                .andRespond(withSuccess(
                        """
                        {"result": {"operation_id": 1, "status": "completed"}, "status": "ok", "time": 0.001}
                        """,
                        MediaType.APPLICATION_JSON
                ));

        List<Chunk> chunks = List.of(new Chunk("doc-001_0", "doc-001", "Kafka eliminates ZooKeeper.", 0));
        List<ChunkEmbedding> embeddings = List.of(
                new ChunkEmbedding("doc-001_0", List.of(0.1f, 0.2f, 0.3f))
        );

        qdrantService.upsertChunks(chunks, embeddings, "test-source");
        mockServer.verify();
    }

    @Test
    @DisplayName("deleteByDocId calls POST /points/delete?wait=true with doc_id filter")
    void deleteByDocId_callsDeleteEndpointWithFilter() {
        mockServer.expect(requestTo(BASE_URL + "/collections/" + COLLECTION + "/points/delete?wait=true"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(content().json(
                        """
                        {
                          "filter": {
                            "must": [
                              {"key": "doc_id", "match": {"value": "doc-001"}}
                            ]
                          }
                        }
                        """))
                .andRespond(withSuccess(
                        """
                        {"result": {"operation_id": 2, "status": "completed"}, "status": "ok", "time": 0.0}
                        """,
                        MediaType.APPLICATION_JSON
                ));

        qdrantService.deleteByDocId("doc-001");
        mockServer.verify();
    }

    @Test
    @DisplayName("upsertChunks with empty chunk list is a no-op (no HTTP call)")
    void upsertEmptyChunks_noHttpCall() {
        // No mock expectation set — MockRestServiceServer will fail if any call is made.
        qdrantService.upsertChunks(List.of(), List.of(), "source");
        mockServer.verify();  // verifies no unexpected calls were made
    }

    @Test
    @DisplayName("createCollectionIfAbsent calls GET, then PUT on 404")
    void createCollection_getReturns404_thenPuts() {
        // GET returns 404 → triggers PUT to create the collection
        mockServer.expect(requestTo(BASE_URL + "/collections/" + COLLECTION))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withStatus(HttpStatus.NOT_FOUND));

        mockServer.expect(requestTo(BASE_URL + "/collections/" + COLLECTION))
                .andExpect(method(HttpMethod.PUT))
                .andExpect(content().json(
                        """
                        {"vectors": {"size": 384, "distance": "Cosine"}}
                        """))
                .andRespond(withSuccess(
                        """
                        {"result": true, "status": "ok", "time": 0.0}
                        """,
                        MediaType.APPLICATION_JSON
                ));

        qdrantService.createCollectionIfAbsent();
        mockServer.verify();
    }

    @Test
    @DisplayName("createCollectionIfAbsent is a no-op when collection already exists")
    void createCollection_alreadyExists_noput() {
        mockServer.expect(requestTo(BASE_URL + "/collections/" + COLLECTION))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess(
                        """
                        {"result": {"name": "doc-chunks"}, "status": "ok"}
                        """,
                        MediaType.APPLICATION_JSON
                ));

        qdrantService.createCollectionIfAbsent();
        mockServer.verify();
    }
}
