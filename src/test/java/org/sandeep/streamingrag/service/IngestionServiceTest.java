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
import org.sandeep.streamingrag.config.MetricsConfig;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.model.DocOp;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for IngestionService.
 *
 * Uses a real SimpleMeterRegistry so we can assert counter values precisely —
 * mocking MeterRegistry would require verifying individual builder calls which is
 * brittle and doesn't prove the metric was actually registered.
 *
 * DeduplicationService and Acknowledgment are mocked.
 */
@ExtendWith(MockitoExtension.class)
class IngestionServiceTest {

    @Mock
    private DeduplicationService deduplicationService;

    @Mock
    private Acknowledgment acknowledgment;

    private MeterRegistry meterRegistry;
    private IngestionService ingestionService;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        ingestionService = new IngestionService(deduplicationService, meterRegistry);
    }

    // ------------------------------------------------------------------
    // CREATE / UPDATE — new or changed content
    // ------------------------------------------------------------------

    @Test
    @DisplayName("CREATE new doc: dedup returns true → offset acknowledged, counter=processed")
    void createNewDoc_shouldAcknowledgeAndCountAsProcessed() {
        when(deduplicationService.checkAndTrack(any())).thenReturn(true);
        DocEvent event = event(DocOp.CREATE, "Some content about Kafka.");

        ingestionService.process(event, acknowledgment);

        verify(acknowledgment).acknowledge();
        assertCounter(DocOp.CREATE, MetricsConfig.RESULT_PROCESSED, 1.0);
    }

    @Test
    @DisplayName("UPDATE with changed content: dedup returns true → processed")
    void updateChangedContent_shouldProcessAndAcknowledge() {
        when(deduplicationService.checkAndTrack(any())).thenReturn(true);
        DocEvent event = event(DocOp.UPDATE, "Updated content.");

        ingestionService.process(event, acknowledgment);

        verify(acknowledgment).acknowledge();
        assertCounter(DocOp.UPDATE, MetricsConfig.RESULT_PROCESSED, 1.0);
    }

    // ------------------------------------------------------------------
    // CREATE / UPDATE — duplicate (same content)
    // ------------------------------------------------------------------

    @Test
    @DisplayName("CREATE duplicate: dedup returns false → offset acknowledged, counter=skipped")
    void createDuplicate_shouldSkipAndAcknowledge() {
        when(deduplicationService.checkAndTrack(any())).thenReturn(false);
        DocEvent event = event(DocOp.CREATE, "Same content as before.");

        ingestionService.process(event, acknowledgment);

        // Offset must still be acknowledged so the consumer advances
        verify(acknowledgment).acknowledge();
        assertCounter(DocOp.CREATE, MetricsConfig.RESULT_SKIPPED, 1.0);
        assertCounter(DocOp.CREATE, MetricsConfig.RESULT_PROCESSED, 0.0);
    }

    // ------------------------------------------------------------------
    // DELETE
    // ------------------------------------------------------------------

    @Test
    @DisplayName("DELETE: dedup service called (to clear Redis key), always processed")
    void deleteDoc_shouldCallDeduplicationAndAcknowledge() {
        when(deduplicationService.checkAndTrack(any())).thenReturn(true);
        DocEvent event = event(DocOp.DELETE, "");

        ingestionService.process(event, acknowledgment);

        verify(deduplicationService).checkAndTrack(event);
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

    /**
     * Finds the counter for the given op + result tag combination and asserts its count.
     * Returns 0.0 when the meter doesn't exist yet (never incremented).
     */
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
