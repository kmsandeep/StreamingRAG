package org.sandeep.streamingrag.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.sandeep.streamingrag.client.EmbeddingClient;
import org.sandeep.streamingrag.client.dto.ChunkEmbedding;
import org.sandeep.streamingrag.client.dto.EmbedResponse;
import org.sandeep.streamingrag.config.MetricsConfig;
import org.sandeep.streamingrag.model.Chunk;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.model.DocOp;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * Unit tests for IngestionService.
 *
 * Uses a real SimpleMeterRegistry so we can assert counter values precisely —
 * mocking MeterRegistry would require verifying individual builder calls which is
 * brittle and doesn't prove the metric was actually registered.
 *
 * DeduplicationService, TextChunker, EmbeddingClient, QdrantService, and Acknowledgment
 * are mocked so each test focuses on the routing logic, not the downstream services.
 */
@ExtendWith(MockitoExtension.class)
class IngestionServiceTest {

    @Mock private DeduplicationService deduplicationService;
    @Mock private TextChunker textChunker;
    @Mock private EmbeddingClient embeddingClient;
    @Mock private QdrantService qdrantService;
    @Mock private Acknowledgment acknowledgment;

    private MeterRegistry meterRegistry;
    private IngestionService ingestionService;

    // A single-chunk embed response reused across tests
    private static final EmbedResponse STUB_EMBED = new EmbedResponse(
            List.of(new ChunkEmbedding("doc-test-001_0", List.of(0.1f, 0.2f))),
            "BAAI/bge-small-en-v1.5", 384
    );
    private static final List<Chunk> STUB_CHUNKS = List.of(
            new Chunk("doc-test-001_0", "doc-test-001", "Some content about Kafka.", 0)
    );

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        ingestionService = new IngestionService(
                deduplicationService, textChunker, embeddingClient, qdrantService, meterRegistry);
    }

    // ------------------------------------------------------------------
    // CREATE / UPDATE — new or changed content
    // ------------------------------------------------------------------

    @Test
    @DisplayName("CREATE new doc: dedup returns true → chunk+embed+upsert, counter=processed")
    void createNewDoc_shouldChunkEmbedUpsertAndAcknowledge() {
        when(deduplicationService.checkAndTrack(any())).thenReturn(true);
        when(textChunker.chunk(any())).thenReturn(STUB_CHUNKS);
        when(embeddingClient.embed(anyList())).thenReturn(STUB_EMBED);

        DocEvent event = event(DocOp.CREATE, "Some content about Kafka.");
        ingestionService.process(event, acknowledgment);

        verify(qdrantService).deleteByDocId("doc-test-001");  // always delete before upsert
        verify(textChunker).chunk(event);
        verify(embeddingClient).embed(STUB_CHUNKS);
        verify(qdrantService).upsertChunks(anyList(), anyList(), anyString());
        verify(acknowledgment).acknowledge();
        assertCounter(DocOp.CREATE, MetricsConfig.RESULT_PROCESSED, 1.0);
    }

    @Test
    @DisplayName("UPDATE with changed content: delete-then-embed, counter=processed")
    void updateChangedContent_shouldDeleteThenEmbedAndAcknowledge() {
        when(deduplicationService.checkAndTrack(any())).thenReturn(true);
        when(textChunker.chunk(any())).thenReturn(STUB_CHUNKS);
        when(embeddingClient.embed(anyList())).thenReturn(STUB_EMBED);

        DocEvent event = event(DocOp.UPDATE, "Updated content.");
        ingestionService.process(event, acknowledgment);

        // delete must happen BEFORE upsert (chunk boundaries may shift on UPDATE)
        var inOrder = inOrder(qdrantService);
        inOrder.verify(qdrantService).deleteByDocId("doc-test-001");
        inOrder.verify(qdrantService).upsertChunks(anyList(), anyList(), anyString());

        verify(acknowledgment).acknowledge();
        assertCounter(DocOp.UPDATE, MetricsConfig.RESULT_PROCESSED, 1.0);
    }

    // ------------------------------------------------------------------
    // CREATE / UPDATE — duplicate (same content)
    // ------------------------------------------------------------------

    @Test
    @DisplayName("CREATE duplicate: dedup returns false → skip, no embed, counter=skipped")
    void createDuplicate_shouldSkipAndAcknowledge() {
        when(deduplicationService.checkAndTrack(any())).thenReturn(false);
        DocEvent event = event(DocOp.CREATE, "Same content as before.");

        ingestionService.process(event, acknowledgment);

        verify(acknowledgment).acknowledge();
        verify(embeddingClient, never()).embed(anyList());
        verify(qdrantService, never()).upsertChunks(anyList(), anyList(), anyString());
        assertCounter(DocOp.CREATE, MetricsConfig.RESULT_SKIPPED, 1.0);
        assertCounter(DocOp.CREATE, MetricsConfig.RESULT_PROCESSED, 0.0);
    }

    // ------------------------------------------------------------------
    // DELETE
    // ------------------------------------------------------------------

    @Test
    @DisplayName("DELETE: qdrant delete + dedup clear called, no embedding, counter=processed")
    void deleteDoc_shouldDeleteFromQdrantAndClearDedup() {
        when(deduplicationService.checkAndTrack(any())).thenReturn(true);
        DocEvent event = event(DocOp.DELETE, "");

        ingestionService.process(event, acknowledgment);

        verify(qdrantService).deleteByDocId("doc-test-001");
        verify(deduplicationService).checkAndTrack(event);  // clears Redis key
        verify(embeddingClient, never()).embed(anyList());
        verify(acknowledgment).acknowledge();
        assertCounter(DocOp.DELETE, MetricsConfig.RESULT_PROCESSED, 1.0);
    }

    // ------------------------------------------------------------------
    // Error handling
    // ------------------------------------------------------------------

    @Test
    @DisplayName("Exception during processing: dead_lettered counter incremented, exception re-thrown")
    void exceptionDuringProcessing_shouldCountDeadLetteredAndRethrow() {
        when(deduplicationService.checkAndTrack(any()))
                .thenThrow(new RuntimeException("Redis connection refused"));
        DocEvent event = event(DocOp.CREATE, "Content that will fail.");

        assertThatThrownBy(() -> ingestionService.process(event, acknowledgment))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Redis connection refused");

        // Offset must NOT be acknowledged — let DefaultErrorHandler retry
        verify(acknowledgment, never()).acknowledge();
        assertCounter(DocOp.CREATE, MetricsConfig.RESULT_DEAD_LETTERED, 1.0);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private DocEvent event(DocOp op, String content) {
        return new DocEvent("doc-test-001", "test-source", content, Instant.now().toString(), op);
    }

    private void assertCounter(DocOp op, String result, double expectedCount) {
        Counter counter = meterRegistry.find(MetricsConfig.EVENTS_PROCESSED)
                .tag(MetricsConfig.TAG_OP, op.name())
                .tag(MetricsConfig.TAG_RESULT, result)
                .counter();
        double actual = (counter == null) ? 0.0 : counter.count();
        assertThat(actual)
                .as("Counter %s[op=%s, result=%s]", MetricsConfig.EVENTS_PROCESSED, op, result)
                .isEqualTo(expectedCount);
    }
}
