package org.sandeep.streamingrag.client;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.sandeep.streamingrag.client.dto.EmbedResponse;
import org.sandeep.streamingrag.exception.EmbeddingServiceException;
import org.sandeep.streamingrag.model.Chunk;
import org.sandeep.streamingrag.model.DocOp;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;

/**
 * Unit tests for EmbeddingClient using Spring's MockRestServiceServer.
 *
 * MockRestServiceServer intercepts RestTemplate calls at the HTTP level, allowing
 * us to test request serialization, response deserialization, and error handling
 * without a real embedding service — and without mocking the RestTemplate interface
 * (which would test implementation details rather than behaviour).
 */
class EmbeddingClientTest {

    private MockRestServiceServer mockServer;
    private EmbeddingClient client;

    private static final String BASE_URL = "http://embedding-service:8001";

    @BeforeEach
    void setUp() {
        RestTemplate restTemplate = new RestTemplate();
        mockServer = MockRestServiceServer.createServer(restTemplate);
        client = new EmbeddingClient(restTemplate, BASE_URL);
    }

    @Test
    @DisplayName("Successful embed call returns response with correct chunk_ids and vectors")
    void successfulEmbed_returnsEmbedResponse() {
        mockServer.expect(requestTo(BASE_URL + "/embed"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andRespond(withSuccess(
                        """
                        {
                          "embeddings": [
                            {"chunkId": "doc-001_0", "vector": [0.1, 0.2, 0.3]},
                            {"chunkId": "doc-001_1", "vector": [0.4, 0.5, 0.6]}
                          ],
                          "model": "BAAI/bge-small-en-v1.5",
                          "dimension": 384
                        }
                        """,
                        MediaType.APPLICATION_JSON
                ));

        List<Chunk> chunks = List.of(
                new Chunk("doc-001_0", "doc-001", "Kafka KRaft eliminates ZooKeeper.", 0),
                new Chunk("doc-001_1", "doc-001", "Single combined broker and controller.", 1)
        );

        EmbedResponse response = client.embed(chunks);

        mockServer.verify();
        assertThat(response.model()).isEqualTo("BAAI/bge-small-en-v1.5");
        assertThat(response.dimension()).isEqualTo(384);
        assertThat(response.embeddings()).hasSize(2);
        assertThat(response.embeddings().get(0).chunkId()).isEqualTo("doc-001_0");
        assertThat(response.embeddings().get(0).vector()).containsExactly(0.1f, 0.2f, 0.3f);
    }

    @Test
    @DisplayName("HTTP 503 from embedding service throws EmbeddingServiceException")
    void http503_throwsEmbeddingServiceException() {
        mockServer.expect(requestTo(BASE_URL + "/embed"))
                .andRespond(withServerError());   // 500

        List<Chunk> chunks = List.of(
                new Chunk("doc-001_0", "doc-001", "Some text.", 0)
        );

        assertThatThrownBy(() -> client.embed(chunks))
                .isInstanceOf(EmbeddingServiceException.class);

        mockServer.verify();
    }

    @Test
    @DisplayName("Connection refused throws EmbeddingServiceException")
    void connectionError_throwsEmbeddingServiceException() {
        // Create a client pointing at an invalid host — no mock server needed
        RestTemplate rt = new RestTemplate();
        EmbeddingClient badClient = new EmbeddingClient(rt, "http://localhost:1");

        List<Chunk> chunks = List.of(new Chunk("doc-x_0", "doc-x", "text", 0));

        assertThatThrownBy(() -> badClient.embed(chunks))
                .isInstanceOf(EmbeddingServiceException.class)
                .hasMessageContaining("Embedding service call failed");
    }

    @Test
    @DisplayName("Request body contains chunk_id and text for each chunk")
    void requestBody_containsChunkIdAndText() {
        mockServer.expect(requestTo(BASE_URL + "/embed"))
                .andExpect(content().json(
                        """
                        {
                          "chunks": [
                            {"chunkId": "doc-002_0", "text": "Vector search with HNSW."}
                          ]
                        }
                        """))
                .andRespond(withSuccess(
                        """
                        {"embeddings": [{"chunkId": "doc-002_0", "vector": [0.9]}],
                         "model": "BAAI/bge-small-en-v1.5", "dimension": 384}
                        """,
                        MediaType.APPLICATION_JSON
                ));

        client.embed(List.of(new Chunk("doc-002_0", "doc-002", "Vector search with HNSW.", 0)));
        mockServer.verify();
    }
}
