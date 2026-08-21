package org.sandeep.streamingrag.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.client.EmbeddingClient;
import org.sandeep.streamingrag.client.dto.EmbedResponse;
import org.sandeep.streamingrag.config.MetricsConfig;
import org.sandeep.streamingrag.model.Chunk;
import org.sandeep.streamingrag.model.DocEvent;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Core ingestion pipeline — routes document events through chunking, embedding, and Qdrant.
 *
 * Phase 3 behaviour:
 *   CREATE:  dedup-check → chunk → embed → Qdrant upsert
 *   UPDATE:  dedup-check → delete all existing Qdrant chunks → chunk → embed → Qdrant upsert
 *            (delete-before-upsert because chunk boundaries shift on content edits)
 *   DELETE:  delete all Qdrant chunks → remove Redis dedup key
 *
 * Why delete before re-embed on UPDATE (not diff)?
 *   Chunk boundaries shift whenever text is inserted or removed (a mid-document insertion
 *   shifts all subsequent chunk indices). A diff would need to compare old/new chunk text,
 *   handle partial overlaps, and re-number IDs — complex and fragile. The tombstone-and-
 *   reinsert approach is simpler, correct, and idempotent: the same event processed twice
 *   produces the same Qdrant state.
 *
 * Error contract:
 *   Any exception propagates unchecked to Spring Kafka's DefaultErrorHandler:
 *     → 3 retries with 1s FixedBackOff
 *     → DLQ (doc-events-dlq) after exhausting retries
 *   Acknowledgment.acknowledge() is only called on the success path, so offsets
 *   are not committed until the record is fully processed or routed to the DLQ.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionService {

    private final DeduplicationService deduplicationService;
    private final TextChunker textChunker;
    private final EmbeddingClient embeddingClient;
    private final QdrantService qdrantService;
    private final MeterRegistry meterRegistry;

    /**
     * Entry point called by IngestionConsumer for each Kafka record.
     *
     * @param event the deserialized document event
     * @param ack   Kafka acknowledgment — called exactly once after successful processing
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
            log.info("[SKIP-DUP] doc_id={} op={} — content hash unchanged, skipping",
                    event.docId(), event.op());
            counter(event.op().name(), MetricsConfig.RESULT_SKIPPED).increment();
            return;
        }

        // For UPDATE: delete all existing chunks first. Chunk boundaries shift when
        // content changes, so we can't rely on old chunk IDs still being valid.
        // For CREATE: there are no prior chunks — deleteByDocId is a no-op.
        qdrantService.deleteByDocId(event.docId());

        List<Chunk> chunks = textChunker.chunk(event);
        if (chunks.isEmpty()) {
            log.warn("[SKIP-EMPTY] doc_id={} op={} — content produced no chunks, skipping embed",
                    event.docId(), event.op());
            counter(event.op().name(), MetricsConfig.RESULT_SKIPPED).increment();
            return;
        }

        EmbedResponse embedResponse = embeddingClient.embed(chunks);
        qdrantService.upsertChunks(chunks, embedResponse.embeddings(), event.source());

        log.info("[INDEXED] doc_id={} op={} source={} chunks={} dim={}",
                event.docId(), event.op(), event.source(),
                chunks.size(), embedResponse.dimension());
        counter(event.op().name(), MetricsConfig.RESULT_PROCESSED).increment();
    }

    private void handleDelete(DocEvent event) {
        qdrantService.deleteByDocId(event.docId());
        deduplicationService.checkAndTrack(event);  // removes the Redis dedup key for this doc_id
        log.info("[DELETED] doc_id={} — all Qdrant chunks removed, dedup key cleared", event.docId());
        counter(event.op().name(), MetricsConfig.RESULT_PROCESSED).increment();
    }

    // ------------------------------------------------------------------
    // Metrics helpers
    // ------------------------------------------------------------------

    private Counter counter(String op, String result) {
        return Counter.builder(MetricsConfig.EVENTS_PROCESSED)
                .description("Number of doc-events processed by the ingestion consumer")
                .tag(MetricsConfig.TAG_OP, op)
                .tag(MetricsConfig.TAG_RESULT, result)
                .register(meterRegistry);
    }

    /**
     * Records publish-to-processed latency (index freshness metric).
     * Skips gracefully if the event timestamp is missing or malformed.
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
}

