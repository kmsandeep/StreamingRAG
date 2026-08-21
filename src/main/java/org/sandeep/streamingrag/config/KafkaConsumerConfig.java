package org.sandeep.streamingrag.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.service.DlqPublisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

/**
 * Kafka consumer factory and listener container configuration.
 *
 * Key decisions documented inline:
 *   - AckMode.RECORD vs BATCH
 *   - FixedBackOff vs ExponentialBackOff
 *   - ErrorHandlingDeserializer wrapping
 *   - concurrency setting
 */
@Slf4j
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.consumer.group-id:rag-ingest}")
    private String consumerGroupId;

    /**
     * Custom ConsumerFactory configured for type-safe DocEvent deserialization.
     *
     * ErrorHandlingDeserializer wraps JsonDeserializer:
     *   If a message arrives that cannot be deserialized (malformed JSON, schema mismatch),
     *   ErrorHandlingDeserializer returns a null value rather than throwing during the poll
     *   loop. The DefaultErrorHandler then routes the raw bytes to the DLQ. Without this
     *   wrapper, a single malformed message would repeatedly fail and block partition progress.
     *
     * Configuration via properties (not constructor calls):
     *   ErrorHandlingDeserializer calls configure() on its delegate during startup, which
     *   overrides any settings applied via method calls before wrapping. Using properties
     *   ensures the correct configuration survives the configure() lifecycle.
     *
     * setUseTypeHeaders(false) / USE_TYPE_INFO_HEADERS:
     *   Our producer disabled __TypeId__ headers (see KafkaConfig). Without disabling this,
     *   JsonDeserializer would look for the header and fail when it's absent.
     *   VALUE_DEFAULT_TYPE tells it what class to deserialize into instead.
     */
    @Bean
    public ConsumerFactory<String, DocEvent> consumerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> props = kafkaProperties.buildConsumerProperties(null);

        // Ensure manual ack mode is enforced at the consumer level too
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // ErrorHandlingDeserializer delegate config — set via properties so they survive configure()
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class.getName());
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, DocEvent.class.getName());
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, "false");
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "org.sandeep.streamingrag.model");

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new ErrorHandlingDeserializer<>()   // delegate wired via props above
        );
    }

    /**
     * Listener container factory used by all @KafkaListener methods in this application.
     *
     * AckMode.MANUAL_IMMEDIATE (vs RECORD or BATCH):
     *   Spring Kafka only injects an Acknowledgment parameter into the listener method
     *   when AckMode is MANUAL or MANUAL_IMMEDIATE. With AckMode.RECORD the container
     *   auto-commits but will NOT provide the Acknowledgment — attempting to use it as
     *   a method parameter causes IllegalStateException at runtime.
     *
     *   MANUAL_IMMEDIATE vs MANUAL:
     *   - MANUAL_IMMEDIATE: offset is committed the moment ack.acknowledge() is called.
     *   - MANUAL: acknowledgments are batched and committed on the next poll cycle.
     *   MANUAL_IMMEDIATE is preferred for the ingestion pipeline because we want offset
     *   progress to be durable immediately after each record succeeds — not deferred to
     *   the next poll. This gives tighter "at-least-once exactly-once-per-success" semantics.
     *
     *   If record N fails, ack is NOT called, so offset N is not committed. The
     *   DefaultErrorHandler retries then routes to DLQ. Only after successful DLQ
     *   publication does the container acknowledge, ensuring no data is silently lost.
     *
     * setConcurrency(1):
     *   One consumer thread handles all partitions assigned to this instance.
     *   Phase 2 has no I/O-bound operations (no embedding API calls) so a single
     *   thread is sufficient. Phase 3 will increase this to match partition count (6)
     *   once the embedding API call adds significant per-record latency.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, DocEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, DocEvent> consumerFactory,
            DefaultErrorHandler errorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, DocEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(errorHandler);
        factory.setConcurrency(3);  // Phase 3: 3 threads — embedding HTTP call adds I/O latency.
        // 3 threads allows 3 partitions to process in parallel, saturating the single-CPU
        // embedding container without overloading it. Increase to 6 when the embedding
        // service scales to multiple workers.
        return factory;
    }

    /**
     * Error handler with retry-then-DLQ behaviour.
     *
     * FixedBackOff(1000ms, 3 retries) rationale:
     *   - Redis unavailability typically resolves in < 1 second (network blip,
     *     brief connection pool exhaustion). Three retries at 1s intervals give
     *     Redis 3 seconds to recover before we give up.
     *   - ExponentialBackOff would be more appropriate for embedding API calls
     *     (Phase 3) which can have longer recovery windows. We'll switch then.
     *   - Total wait before DLQ = 3 × 1s = 3 seconds. Acceptable for a non-latency-
     *     critical ingestion pipeline; would not be acceptable for a query path.
     *
     * After max retries: DlqPublisher.recoverer() sends the original record to
     * doc-events-dlq with failure headers. The consumer then acknowledges and moves on.
     */
    @Bean
    public DefaultErrorHandler errorHandler(DlqPublisher dlqPublisher) {
        FixedBackOff backOff = new FixedBackOff(1_000L, 3L);
        DefaultErrorHandler handler = new DefaultErrorHandler(dlqPublisher.recoverer(), backOff);

        // Log at WARN on each retry attempt so we have visibility before the DLQ route
        handler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("[RETRY] attempt={}/{} doc_id={} error={}",
                        deliveryAttempt, 3, record.key(), ex.getMessage()));

        return handler;
    }
}
