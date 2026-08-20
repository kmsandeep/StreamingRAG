package org.sandeep.streamingrag.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.StringSerializer;
import org.sandeep.streamingrag.model.DocEvent;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.Map;

/**
 * Kafka producer wiring and topic definitions.
 *
 * Topics are declared as @Bean (NewTopic) so KafkaAdmin creates them on
 * application startup if they don't already exist. The kafka-init container
 * in docker-compose.yml does the same at the Docker level — both paths are
 * intentionally idempotent (--if-not-exists / create-if-absent).
 */
@Configuration
public class KafkaConfig {

    /**
     * Custom ProducerFactory instead of relying on Spring Boot's auto-configured one,
     * because we need to disable the __TypeId__ header that JsonSerializer adds by default.
     *
     * Why disable __TypeId__?
     * Spring's JsonSerializer normally injects a Kafka header "__TypeId__" containing
     * the fully-qualified Java class name of the payload. This tightly couples every
     * consumer to the producer's Java class structure. The Python embedding service
     * (Phase 3) and any future non-JVM consumers would receive a header they don't
     * understand. Disabling it keeps messages schema-agnostic and portable — the JSON
     * payload alone is the contract.
     *
     * All other producer settings (bootstrap-servers, acks, retries, idempotence)
     * are read from application.yml via KafkaProperties, so they remain configurable
     * without code changes.
     */
    @Bean
    public ProducerFactory<String, DocEvent> producerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> props = kafkaProperties.buildProducerProperties(null);
        props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, false);
        return new DefaultKafkaProducerFactory<>(props, new StringSerializer(), new JsonSerializer<>());
    }

    @Bean
    public KafkaTemplate<String, DocEvent> kafkaTemplate(ProducerFactory<String, DocEvent> pf) {
        return new KafkaTemplate<>(pf);
    }

    /**
     * DLQ-specific KafkaTemplate, typed Object/Object so DeadLetterPublishingRecoverer
     * can publish the failed ConsumerRecord without type-casting issues.
     *
     * Why a separate template instead of reusing the typed KafkaTemplate<String, DocEvent>?
     * DeadLetterPublishingRecoverer expects KafkaOperations<Object, Object>. The typed
     * template would require an unsafe cast. A dedicated template is cleaner and avoids
     * accidentally using it for business publishes (it's @Qualifier-gated).
     */
    @Bean("dlqKafkaTemplate")
    public KafkaTemplate<Object, Object> dlqKafkaTemplate(KafkaProperties kafkaProperties) {
        Map<String, Object> props = kafkaProperties.buildProducerProperties(null);
        props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, false);
        // Use class config keys instead of passing typed Serializer instances —
        // avoids type-inference conflict between Serializer<String> and Serializer<Object>.
        props.put(org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class);
        props.put(org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                JsonSerializer.class);
        DefaultKafkaProducerFactory<Object, Object> factory = new DefaultKafkaProducerFactory<>(props);
        return new KafkaTemplate<>(factory);
    }

    /**
     *
     * 6 partitions rationale:
     * - Allows up to 6 parallel consumers in the rag-ingest consumer group.
     * - Partition key = doc_id means all ops for a document are ordered within one partition.
     * - More partitions = more parallelism, but each partition is an independent ordered log
     *   with its own replication overhead. Don't over-partition for a single broker.
     * - 6 is a pragmatic starting point; tune upward once ingestion throughput is measured.
     */
    @Bean
    public NewTopic docEventsTopic() {
        return TopicBuilder.name("doc-events")
                .partitions(6)
                .replicas(1)  // single broker in dev — increase to 3 in production
                .build();
    }

    /**
     * doc-events-dlq — dead-letter queue for events that fail processing after retries.
     *
     * 1 partition is intentional: DLQ events are exceptional, low-volume, and don't
     * need parallel consumption. Keeping it narrow limits resource use and makes
     * manual inspection easier (all failures in one place, fully ordered by time).
     */
    @Bean
    public NewTopic docEventsDlqTopic() {
        return TopicBuilder.name("doc-events-dlq")
                .partitions(1)
                .replicas(1)
                .build();
    }
}
