package org.sandeep.streamingrag.service;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.sandeep.streamingrag.api.QueryResponse;
import org.sandeep.streamingrag.client.EmbeddingClient;
import org.sandeep.streamingrag.client.OllamaClient;
import org.sandeep.streamingrag.client.dto.ChunkEmbedding;
import org.sandeep.streamingrag.client.dto.EmbedResponse;
import org.sandeep.streamingrag.exception.OllamaException;
import org.sandeep.streamingrag.model.ScoredPoint;

import java.lang.reflect.Field;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for QueryService.
 * All downstream dependencies are mocked.
 */
@ExtendWith(MockitoExtension.class)
class QueryServiceTest {

    @Mock private EmbeddingClient embeddingClient;
    @Mock private QdrantService   qdrantService;
    @Mock private OllamaClient    ollamaClient;
    @Mock private PromptBuilder   promptBuilder;

    private QueryService queryService;

    // A minimal embed response: single vector
    private static final EmbedResponse EMBED_RESP = new EmbedResponse(
            List.of(new ChunkEmbedding("query", List.of(0.1f, 0.2f, 0.3f))),
            "test-model", 3
    );

    private static ScoredPoint point(String docId, float score) {
        return new ScoredPoint(docId, docId + "_0", 0, "src", "text about " + docId, score);
    }

    @BeforeEach
    void setUp() throws Exception {
        queryService = new QueryService(
                embeddingClient, qdrantService, ollamaClient, promptBuilder, new SimpleMeterRegistry()
        );
        setField(queryService, "topK", 5);
        setField(queryService, "minScore", 0.0f);
    }

    private static void setField(Object t, String name, Object value) throws Exception {
        Field f = t.getClass().getDeclaredField(name);
        f.setAccessible(true);
        f.set(t, value);
    }

    // -------------------------------------------------------------------------

    @Test
    @DisplayName("Normal flow: returns answer with sources")
    void normalFlow_returnsAnswerWithSources() {
        when(embeddingClient.embed(any())).thenReturn(EMBED_RESP);
        when(qdrantService.searchByVector(any(), anyInt()))
                .thenReturn(List.of(point("kafka-guide", 0.91f)));
        when(promptBuilder.build(any(), any()))
                .thenReturn(new PromptBuilder.PromptParts("system", "user"));
        when(ollamaClient.chat(anyString(), anyString()))
                .thenReturn("Kafka uses partition keys for ordering.");

        QueryResponse response = queryService.query("What is a partition key?");

        assertThat(response.answer()).contains("partition keys");
        assertThat(response.sources()).hasSize(1);
        assertThat(response.sources().get(0).docId()).isEqualTo("kafka-guide");
        assertThat(response.queryLatencyMs()).isGreaterThanOrEqualTo(0);
    }

    @Test
    @DisplayName("Empty search results → hedged response, LLM never called")
    void emptySearchResults_returnsHedgedResponse() {
        when(embeddingClient.embed(any())).thenReturn(EMBED_RESP);
        when(qdrantService.searchByVector(any(), anyInt())).thenReturn(List.of());

        QueryResponse response = queryService.query("What is ZooKeeper?");

        assertThat(response.answer()).contains("don't have enough information");
        assertThat(response.sources()).isEmpty();
        verify(ollamaClient, never()).chat(anyString(), anyString());
    }

    @Test
    @DisplayName("All results below minScore → hedged response")
    void allResultsBelowMinScore_returnsHedgedResponse() throws Exception {
        setField(queryService, "minScore", 0.8f);
        when(embeddingClient.embed(any())).thenReturn(EMBED_RESP);
        when(qdrantService.searchByVector(any(), anyInt()))
                .thenReturn(List.of(point("doc-1", 0.5f)));  // below 0.8 threshold

        QueryResponse response = queryService.query("Obscure question");

        assertThat(response.answer()).contains("don't have enough information");
        verify(ollamaClient, never()).chat(anyString(), anyString());
    }

    @Test
    @DisplayName("Ollama throws OllamaException → propagates to controller")
    void ollamaFailure_exceptionPropagates() {
        when(embeddingClient.embed(any())).thenReturn(EMBED_RESP);
        when(qdrantService.searchByVector(any(), anyInt()))
                .thenReturn(List.of(point("doc-1", 0.9f)));
        when(promptBuilder.build(any(), any()))
                .thenReturn(new PromptBuilder.PromptParts("sys", "user"));
        when(ollamaClient.chat(anyString(), anyString()))
                .thenThrow(new OllamaException("connection refused"));

        assertThatThrownBy(() -> queryService.query("What is Redis?"))
                .isInstanceOf(OllamaException.class)
                .hasMessageContaining("connection refused");
    }

    @Test
    @DisplayName("Sources list matches the retrieved ScoredPoints")
    void sources_matchSearchResults() {
        when(embeddingClient.embed(any())).thenReturn(EMBED_RESP);
        when(qdrantService.searchByVector(any(), anyInt())).thenReturn(List.of(
                point("doc-a", 0.95f),
                point("doc-b", 0.82f)
        ));
        when(promptBuilder.build(any(), any()))
                .thenReturn(new PromptBuilder.PromptParts("sys", "user"));
        when(ollamaClient.chat(anyString(), anyString())).thenReturn("answer");

        QueryResponse response = queryService.query("Multi-source question?");

        assertThat(response.sources()).hasSize(2);
        assertThat(response.sources().get(0).docId()).isEqualTo("doc-a");
        assertThat(response.sources().get(1).docId()).isEqualTo("doc-b");
        assertThat(response.sources().get(0).score()).isEqualTo(0.95f);
    }
}
