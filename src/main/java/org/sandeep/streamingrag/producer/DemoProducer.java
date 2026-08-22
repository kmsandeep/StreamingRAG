package org.sandeep.streamingrag.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.model.DocOp;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

/**
 * Phase 5 demo producer — publishes configurable batches of events with unique,
 * query-verifiable content for the resilience and freshness demo.
 *
 * Activate with Spring profile "demo":
 *   java -jar target/streaming-rag-*.jar \
 *       --spring.profiles.active=demo \
 *       --spring.kafka.bootstrap-servers=localhost:29092 \
 *       --demo.prefix=fresh \
 *       --demo.doc-count=1
 *
 * Why a dedicated demo profile instead of reusing "producer"?
 *   DocEventProducer (producer profile) publishes a fixed set of 5 canonical events.
 *   DemoProducer publishes N events with prefix-based IDs and content that references
 *   the doc_id inline — making query assertions deterministic and independently
 *   verifiable per document. The two profiles are intentionally separate so the
 *   demo script can produce distinct "fresh" and "outage" batches.
 *
 * Content templates cover real architectural topics from this project, so the
 * embedding model produces high-quality, distinguishable vectors for each doc.
 * Each template embeds {DOC_ID} verbatim so vector search can return the exact
 * document in the query assertion step.
 */
@Slf4j
@Component
@Profile("demo")
@RequiredArgsConstructor
public class DemoProducer implements CommandLineRunner {

    private static final String TOPIC = "doc-events";

    /**
     * Eight content templates covering distinct technical topics from this project.
     * Using project-internal topics ensures the embedding model has seen related
     * vocabulary during pre-training, improving retrieval precision in the demo.
     *
     * Each template includes {DOC_ID} so a targeted query like
     * "What does document demo-outage-005 describe?" returns exactly that document.
     */
    private static final List<String> CONTENT_TEMPLATES = List.of(

        // Template 0 — used for "fresh" batch: embedding model details
        "Document {DOC_ID}: BAAI/bge-small-en-v1.5 is a compact bidirectional encoder " +
        "that produces 384-dimensional L2-normalised vectors optimised for cosine " +
        "similarity search. With only 33M parameters it achieves competitive results on " +
        "the BEIR semantic retrieval benchmark. L2 normalisation converts cosine " +
        "similarity to a pure dot-product, enabling Qdrant's HNSW index to use SIMD " +
        "intrinsics for maximum throughput. CPU-only inference completes in under 20ms " +
        "per batch of 32 chunks, making it ideal for containerised RAG pipelines with " +
        "no GPU dependency.",

        // Template 1 — Kafka KRaft consensus
        "Document {DOC_ID}: Apache Kafka 3.3 introduced KRaft mode as production-ready, " +
        "replacing ZooKeeper with an embedded Raft consensus protocol. This eliminates a " +
        "second distributed system from the operational footprint. Controller election " +
        "latency drops from seconds to milliseconds under KRaft. The partition metadata " +
        "log is now co-located with the broker, enabling faster startup and simpler " +
        "disaster recovery. As of Kafka 3.7, ZooKeeper mode is deprecated and scheduled " +
        "for removal in Kafka 4.0.",

        // Template 2 — Redis deduplication
        "Document {DOC_ID}: SHA-256 content hashing in Redis provides O(1) deduplication " +
        "for streaming ingestion pipelines. Each document's content is hashed and stored " +
        "as key dedup:{doc_id} with the 64-character hex digest as the value. On " +
        "re-delivery, the consumer recomputes the hash and skips processing if it matches " +
        "the stored value. This pattern tolerates at-least-once Kafka delivery without " +
        "duplicate embeddings accumulating in Qdrant. Atomicity is guaranteed because " +
        "Kafka's partition key routes all events for a given doc_id to a single " +
        "partition, ensuring single-threaded consumption per document.",

        // Template 3 — Qdrant vector database
        "Document {DOC_ID}: Qdrant is a purpose-built vector similarity search engine " +
        "written in Rust. Its HNSW (Hierarchical Navigable Small World) index provides " +
        "approximate nearest-neighbour search with sub-linear query complexity. Filtered " +
        "vector search combines ANN with metadata predicates in a single query, avoiding " +
        "post-filtering precision loss. Payload indexing on the doc_id field enables " +
        "efficient delete-by-doc_id for UPDATE event semantics. Upsert-by-ID makes the " +
        "ingestion pipeline idempotent: re-processing the same chunk_id overwrites the " +
        "existing vector rather than creating a duplicate.",

        // Template 4 — Spring Kafka consumer config
        "Document {DOC_ID}: Spring Kafka's AckMode.MANUAL_IMMEDIATE commits the offset " +
        "synchronously immediately after the listener returns. Combined with " +
        "DefaultErrorHandler and FixedBackOff, this gives precise failure semantics: " +
        "a failing record is retried up to N times before being forwarded to the " +
        "dead-letter topic. The offset is only committed after successful processing or " +
        "DLQ routing, preventing message loss on consumer crashes. Consumer group ID " +
        "rag-ingest with partition key doc_id ensures that CREATE, UPDATE, and DELETE " +
        "operations for the same document are always consumed in production order.",

        // Template 5 — Event sourcing durability
        "Document {DOC_ID}: Kafka's append-only log provides durable event sourcing " +
        "semantics. Published events persist in the topic for the configured retention " +
        "period regardless of whether any consumer is running. Consumer group offsets " +
        "track the last acknowledged position per partition, enabling exact replay from " +
        "any historical point. When a consumer restarts after an outage, it resumes from " +
        "the last committed offset with zero data loss. This is the core durability " +
        "property demonstrated in the Phase 5 resilience proof: 8 documents published " +
        "during the consumer outage window are all indexed after restart.",

        // Template 6 — RAG retrieval pipeline
        "Document {DOC_ID}: Retrieval-Augmented Generation grounds LLM responses in " +
        "verified source documents by embedding both the query and corpus in the same " +
        "vector space. At query time, the top-k most similar chunks are retrieved via " +
        "approximate nearest-neighbour search and injected into the LLM prompt as " +
        "numbered context blocks. The LLM is instructed to cite only the provided " +
        "context, preventing hallucination on knowledge-intensive tasks. Freshness is " +
        "maintained by continuously ingesting new documents through the Kafka pipeline, " +
        "making them queryable within seconds of the publish event.",

        // Template 7 — Observability with Micrometer
        "Document {DOC_ID}: Micrometer provides a vendor-neutral metrics facade for " +
        "Spring Boot applications. Counters track event throughput by op type and result " +
        "(processed, skipped, dead-lettered). Timers capture p50/p95/p99 latency for the " +
        "full ingestion pipeline from Kafka consume to Qdrant upsert. The ingestion " +
        "latency timer measures the wall-clock gap between the event's publish timestamp " +
        "and the consumer processing time, providing an index freshness metric. " +
        "Prometheus scrapes the /actuator/prometheus endpoint every 15 seconds; " +
        "Grafana dashboards visualise consumer lag alongside embedding call latency."
    );

    private final KafkaTemplate<String, DocEvent> kafkaTemplate;

    /** Number of events to publish. Each event gets a doc_id of {prefix}-{NNN}. */
    @Value("${demo.doc-count:1}")
    private int docCount;

    /** Prefix for generated doc_ids (e.g. "fresh" → demo-fresh-001). */
    @Value("${demo.prefix:demo}")
    private String prefix;

    @Override
    public void run(String... args) {
        log.info("=== Streaming RAG — Demo Producer ===");
        log.info("Publishing {} event(s) with prefix '{}' to topic '{}'", docCount, prefix, TOPIC);

        for (int i = 1; i <= docCount; i++) {
            String docId   = "demo-" + prefix + "-" + String.format("%03d", i);
            String content = buildContent(docId, i);
            DocEvent event = new DocEvent(docId, "demo-script", content, Instant.now().toString(), DocOp.CREATE);

            kafkaTemplate.send(TOPIC, docId, event)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("FAILED  doc_id={} — {}", docId, ex.getMessage());
                        } else {
                            var meta = result.getRecordMetadata();
                            log.info("SENT    doc_id={} → partition={} offset={}",
                                    docId, meta.partition(), meta.offset());
                        }
                    });
        }

        kafkaTemplate.flush();
        log.info("=== {} event(s) flushed. DemoProducer done. ===", docCount);
    }

    /**
     * Selects a content template by round-robin index and injects the doc_id.
     * Round-robin across templates ensures each document covers a distinct topic,
     * producing well-separated embedding vectors that are easy to retrieve individually.
     */
    private String buildContent(String docId, int seqIndex) {
        int templateIndex = (seqIndex - 1) % CONTENT_TEMPLATES.size();
        return CONTENT_TEMPLATES.get(templateIndex).replace("{DOC_ID}", docId);
    }
}
