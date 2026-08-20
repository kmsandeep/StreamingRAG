package org.sandeep.streamingrag.consumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.service.IngestionService;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka listener for the "doc-events" topic, consumer group "rag-ingest".
 *
 * This class is the transport layer only — it receives the ConsumerRecord from
 * Kafka and immediately delegates to IngestionService. No business logic here.
 *
 * @Profile("consumer"):
 *   The listener is only activated when the application runs with profile=consumer.
 *   This prevents the ingestion loop from starting in the producer or query-api profiles,
 *   which would waste a consumer group slot and compete for partition assignments.
 *
 * Partition key = doc_id (set by DocEventProducer):
 *   All CREATE → UPDATE → DELETE events for a given doc_id land on the same partition.
 *   Kafka guarantees that messages within a partition are consumed in production order.
 *   This means: if a producer sends UPDATE then DELETE for the same doc, the consumer
 *   will always process UPDATE before DELETE — even if network jitter causes them to
 *   arrive at different times. Without this key, round-robin partitioning could produce
 *   the DELETE before the UPDATE, leaving a stale vector in Qdrant.
 *
 * containerFactory = "kafkaListenerContainerFactory":
 *   Explicitly references the bean defined in KafkaConsumerConfig, which has AckMode.RECORD
 *   and the DLQ error handler wired in. This is the default bean name but stated explicitly
 *   to make the dependency visible at a glance.
 */
@Slf4j
@Component
@Profile("consumer")
@RequiredArgsConstructor
public class IngestionConsumer {

    private final IngestionService ingestionService;

    @KafkaListener(
            topics = "doc-events",
            groupId = "${spring.kafka.consumer.group-id:rag-ingest}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, DocEvent> record, Acknowledgment ack) {
        DocEvent event = record.value();

        if (event == null) {
            // ErrorHandlingDeserializer returned null — deserialization failed.
            // The original bytes are already in the DLQ via the error handler.
            // We just ack here to advance the offset and avoid a stuck consumer.
            log.error("[CONSUMER] Null event (deserialization failure) at partition={} offset={} key={} — skipping",
                    record.partition(), record.offset(), record.key());
            ack.acknowledge();
            return;
        }

        log.debug("[CONSUMER] Received doc_id={} op={} partition={} offset={}",
                event.docId(), event.op(), record.partition(), record.offset());

        ingestionService.process(event, ack);
    }
}
