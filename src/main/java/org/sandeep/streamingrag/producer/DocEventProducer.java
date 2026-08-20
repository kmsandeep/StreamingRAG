package org.sandeep.streamingrag.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.model.DocOp;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

/**
 * Phase 1 CLI producer — smoke-tests the full Kafka pipeline.
 *
 * Activate with Spring profile "producer":
 *   mvn spring-boot:run -Dspring-boot.run.profiles=producer
 *   java -jar target/streaming-rag-*.jar --spring.profiles.active=producer
 *
 * The producer is intentionally simple: publish a fixed set of representative
 * events, wait for broker acknowledgements, then exit. In a real system the
 * event source is a Kafka Connect connector, a CDC stream, or another service.
 *
 * Sample events cover all three ops (CREATE / UPDATE / DELETE) and are designed
 * to exercise Phase 2 idempotency:
 *   - Run producer once  → all 5 events processed.
 *   - Run producer again → all 5 events skipped (same content hash).
 *   - Change content in a CREATE → that doc is reprocessed on the next run.
 */
@Slf4j
@Component
@Profile("producer")
@RequiredArgsConstructor
public class DocEventProducer implements CommandLineRunner {

    private static final String TOPIC = "doc-events";

    private final KafkaTemplate<String, DocEvent> kafkaTemplate;

    @Override
    public void run(String... args) {
        List<DocEvent> events = sampleEvents();
        log.info("=== Streaming RAG — Phase 1 Producer ===");
        log.info("Publishing {} events to topic '{}'", events.size(), TOPIC);

        for (DocEvent event : events) {
            /*
             * Partition key = doc_id
             *
             * All messages for a given doc_id are hashed to the same partition.
             * This is the core ordering guarantee: CREATE → UPDATE → DELETE for
             * the same document are always consumed in production order.
             *
             * Without this key, Kafka uses round-robin assignment, so an UPDATE
             * could land on partition-2 while its preceding CREATE is still
             * pending on partition-5 — causing the consumer to process events
             * out of order and produce an invalid state.
             */
            kafkaTemplate.send(TOPIC, event.docId(), event)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("FAILED  doc_id={} op={} — {}", event.docId(), event.op(), ex.getMessage());
                        } else {
                            var meta = result.getRecordMetadata();
                            log.info("SENT    doc_id={} op={} → partition={} offset={}",
                                    event.docId(), event.op(), meta.partition(), meta.offset());
                        }
                    });
        }

        /*
         * flush() blocks until all async sends are acknowledged by the broker (or fail).
         * Without this, the JVM could exit before the last messages complete their
         * async round-trip — especially relevant when linger.ms > 0 and the send
         * is still batching in memory.
         */
        kafkaTemplate.flush();
        log.info("=== All events flushed. Producer done. ===");
    }

    /**
     * Five representative events:
     *   3 CREATEs  — realistic technical content (good for Phase 4 Q&A demo)
     *   1 UPDATE   — same doc_id as first CREATE, different content
     *                → same partition, guaranteed ordered after CREATE
     *                → Phase 2 hash check will detect content change and reprocess
     *   1 DELETE   — empty content (correct: consumer ignores content for DELETE ops)
     */
    private List<DocEvent> sampleEvents() {
        String now = Instant.now().toString();
        return List.of(
                new DocEvent(
                        "doc-kafka-kraft-001",
                        "tech-blog.example.com",
                        "Apache Kafka 3.3 introduced KRaft (Kafka Raft) as production-ready, "
                        + "eliminating the ZooKeeper dependency. KRaft embeds a Raft consensus "
                        + "protocol directly in the broker, reducing operational complexity and "
                        + "improving startup times by up to 3x in benchmarks.",
                        now, DocOp.CREATE),

                new DocEvent(
                        "doc-rag-overview-002",
                        "arxiv.org",
                        "Retrieval-Augmented Generation (RAG) grounds large language model outputs "
                        + "by retrieving relevant documents at query time. Unlike pure parametric "
                        + "memory, RAG allows models to cite specific sources and reduces "
                        + "hallucination on knowledge-intensive tasks. Key metrics: precision@k, "
                        + "faithfulness score, and answer relevance.",
                        now, DocOp.CREATE),

                new DocEvent(
                        "doc-qdrant-guide-003",
                        "docs.qdrant.tech",
                        "Qdrant is a vector similarity search engine built in Rust. It supports "
                        + "filtered search (ANN + metadata predicates), named vectors for "
                        + "multi-modal use cases, and payload indexing. The gRPC API offers "
                        + "lower latency than REST for high-throughput embedding upserts.",
                        now, DocOp.CREATE),

                // UPDATE for doc-kafka-kraft-001 — same doc_id → same partition → ordered after CREATE.
                // Content differs → Phase 2 SHA-256 check will detect change and re-embed.
                new DocEvent(
                        "doc-kafka-kraft-001",
                        "tech-blog.example.com",
                        "Apache Kafka 3.3 introduced KRaft as production-ready. "
                        + "UPDATE: As of Kafka 3.7, ZooKeeper mode is deprecated and will be "
                        + "removed in Kafka 4.0. Migration tooling (kafka-storage.sh) can convert "
                        + "existing clusters without data loss.",
                        now, DocOp.UPDATE),

                // DELETE — empty content is intentional: the consumer ignores content for DELETE.
                // Keeping the field present (empty string) maintains a consistent schema on the wire.
                new DocEvent(
                        "doc-deprecated-004",
                        "internal-wiki.example.com",
                        "",
                        now, DocOp.DELETE)
        );
    }
}
