package org.sandeep.streamingrag.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.stereotype.Component;

/**
 * Configures the dead-letter routing strategy for the ingestion consumer.
 *
 * Why a dedicated class rather than inlining in KafkaConsumerConfig?
 *   Single Responsibility: DLQ routing policy (destination topic, logging, future alerting)
 *   is a separate concern from consumer factory wiring. If we later want to add metrics
 *   for DLQ events or route by exception type, changes are isolated here.
 *
 * Default DeadLetterPublishingRecoverer behaviour we override:
 *   By default the recoverer routes to "{original-topic}.DLT". We override the destination
 *   to always route to "doc-events-dlq", which:
 *   a) Matches the topic we created in KafkaConfig (1 partition, named DLQ).
 *   b) Keeps a single DLQ for all ingestion failures regardless of source topic name changes.
 *   c) Makes replay scripts simple — always consume from one place.
 *
 * Headers appended by DeadLetterPublishingRecoverer automatically (no extra code needed):
 *   kafka_dlt-original-topic, kafka_dlt-original-partition, kafka_dlt-original-offset,
 *   kafka_dlt-exception-message, kafka_dlt-exception-fqcn, kafka_dlt-exception-stacktrace
 */
@Slf4j
@Component
public class DlqPublisher {

    private static final String DLQ_TOPIC = "doc-events-dlq";

    private final KafkaTemplate<Object, Object> dlqTemplate;

    public DlqPublisher(@Qualifier("dlqKafkaTemplate") KafkaTemplate<Object, Object> dlqTemplate) {
        this.dlqTemplate = dlqTemplate;
    }

    /**
     * Builds a DeadLetterPublishingRecoverer that:
     *   - Always routes to doc-events-dlq partition 0 (DLQ is 1-partition by design)
     *   - Logs structured context for every DLQ event so on-call can triage without
     *     needing to consume the DLQ topic manually
     */
    public DeadLetterPublishingRecoverer recoverer() {
        return new DeadLetterPublishingRecoverer(dlqTemplate, this::resolveDestination);
    }

    private TopicPartition resolveDestination(ConsumerRecord<?, ?> record, Exception ex) {
        log.error(
                "[DLQ] Routing to {} — originalTopic={} partition={} offset={} key={} error={}",
                DLQ_TOPIC,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                ex.getMessage()
        );
        return new TopicPartition(DLQ_TOPIC, 0);
    }
}
