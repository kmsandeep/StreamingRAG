package org.sandeep.streamingrag.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.config.MetricsConfig;
import org.sandeep.streamingrag.model.DocEvent;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * Core ingestion pipeline — routes document events to the correct handler based on operation type.
 *
 * Phase 2 behaviour:
 *   - CREATE / UPDATE: dedup-check → if new/changed: log [WOULD-EMBED], record metrics
 *                                   → if duplicate: log [SKIP-DUP], record metrics
 *   - DELETE:          always:       log [WOULD-DELETE-CHUNKS], record metrics
 *
 * Phases 3+ will replace the [WOULD-*] log lines with real chunking, embedding,
 * and Qdrant upsert/delete calls. The routing and dedup logic here stays unchanged.
 *
 * Error contract:
 *   On any exception, the counter is incremented with result=dead_lettered, then the
 *   exception is re-thrown. The caller (IngestionConsumer) does NOT catch it — Spring
 *   Kafka's DefaultErrorHandler will retry up to 3 times, then route to doc-events-dlq.
 *   Acknowledgment.acknowledge() is only called on success paths, so Kafka offsets are
 *   only committed after a record completes successfully or is sent to the DLQ.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionService {

    /*
     * Rough token estimation for chunk count logging.
     * 1 token ≈ 4 characters for English prose (OpenAI's rule of thumb).
     * This is only used for the Phase 2 [WOULD-EMBED] log message — Phase 3's
     * real chunker uses a proper token counter (e.g., via the tokenizer library).
     */
    private static final int CHARS_PER_TOKEN = 4;
    private static final int CHUNK_SIZE_TOKENS = 500;

    private final DeduplicationService deduplicationService;
    private final MeterRegistry meterRegistry;

    /**
     * Entry point called by IngestionConsumer for each Kafka record.
     *
     * @param event the deserialized document event
     * @param ack   Kafka acknowledgment — must be called exactly once per successful record
     */
    public void process(DocEvent event, Acknowledgment ack) {
        try {
            switch (event.op()) {
                case CREATE, UPDATE -> handleUpsert(event);
                case DELETE          -> handleDelete(event);
            }
            recordLatency(event);
            ack.acknowledge();  // commit offset only after successful processing
        } catch (Exception ex) {
            log.error("[ERROR] Processing failed doc_id={} op={}: {}",
                    event.docId(), event.op(), ex.getMessage(), ex);
            counter(event.op().name(), MetricsConfig.RESULT_DEAD_LETTERED).increment();
            throw ex;  // propagate to DefaultErrorHandler for retry → DLQ
        }
    }

    // ------------------------------------------------------------------
    // Operation handlers
    // ------------------------------------------------------------------

    private void handleUpsert(DocEvent event) {
        boolean shouldProcess = deduplicationService.checkAndTrack(event);

        if (!shouldProcess) {
            log.info("[SKIP-DUP]    doc_id={} op={} — content hash unchanged, skipping",
                    event.docId(), event.op());
            counter(event.op().name(), MetricsConfig.RESULT_SKIPPED).increment();
            return;
        }

        int estimatedChunks = estimateChunks(event.content());
        log.info("[WOULD-EMBED] doc_id={} op={} source={} ~{} chunks — Phase 3 will chunk+embed here",
                event.docId(), event.op(), event.source(), estimatedChunks);
        counter(event.op().name(), MetricsConfig.RESULT_PROCESSED).increment();
    }

    private void handleDelete(DocEvent event) {
        deduplicationService.checkAndTrack(event);  // removes the Redis dedup key
        log.info("[WOULD-DELETE-CHUNKS] doc_id={} — Phase 3 will remove all Qdrant chunks here",
                event.docId());
        counter(event.op().name(), MetricsConfig.RESULT_PROCESSED).increment();
    }

    // ------------------------------------------------------------------
    // Metrics helpers
    // ------------------------------------------------------------------

    /**
     * Returns (or creates) the counter for a given op + result combination.
     * Micrometer caches meters by name+tags, so repeated calls are O(1) map lookups.
     */
    private Counter counter(String op, String result) {
        return Counter.builder(MetricsConfig.EVENTS_PROCESSED)
                .description("Number of doc-events processed by the ingestion consumer")
                .tag(MetricsConfig.TAG_OP, op)
                .tag(MetricsConfig.TAG_RESULT, result)
                .register(meterRegistry);
    }

    /**
     * Records how long it took from event publication to consumer processing.
     *
     * Why measure this?
     *   This is the "index freshness" latency — the window during which a published
     *   document is not yet queryable. For the portfolio demo (Phase 5), we want to
     *   show that this stays in single-digit seconds under normal conditions and
     *   grows (consumer lag) during an outage.
     *
     * If the event timestamp is malformed (e.g., missing or wrong format), we skip
     * the timer rather than crashing the consumer. Metric gaps are acceptable; data
     * loss is not.
     */
    private void recordLatency(DocEvent event) {
        if (event.timestamp() == null || event.timestamp().isBlank()) return;
        try {
            Instant published = Instant.parse(event.timestamp());
            long latencyMs = Duration.between(published, Instant.now()).toMillis();
            Timer.builder(MetricsConfig.INGESTION_LATENCY)
                    .description("Latency from event publish timestamp to consumer processing (index freshness)")
                    .register(meterRegistry)
                    .record(latencyMs, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            log.warn("[METRICS] Could not record latency for doc_id={} timestamp='{}': {}",
                    event.docId(), event.timestamp(), e.getMessage());
        }
    }

    // ------------------------------------------------------------------
    // Utilities
    // ------------------------------------------------------------------

    private int estimateChunks(String content) {
        if (content == null || content.isBlank()) return 0;
        int estimatedTokens = content.length() / CHARS_PER_TOKEN;
        return Math.max(1, (int) Math.ceil((double) estimatedTokens / CHUNK_SIZE_TOKENS));
    }
}
