package org.sandeep.streamingrag.consumer;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.model.DocOp;
import org.sandeep.streamingrag.service.IngestionService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Integration test for the full Kafka → IngestionConsumer → IngestionService pipeline.
 *
 * What this test proves (Phase 2 acceptance criteria):
 *   1. A published DocEvent is deserialized and delivered to IngestionService.process().
 *   2. When the same event is published twice, process() is called twice — dedup logic
 *      inside IngestionService (unit-tested separately) handles the skip decision.
 *
 * Why @MockBean IngestionService instead of testing dedup end-to-end here?
 *   This test owns the transport layer (Kafka → listener → service call). The dedup
 *   logic is owned by DeduplicationServiceTest and IngestionServiceTest. Mixing both
 *   concerns here would require a live Redis, making the test slower and harder to run
 *   in CI. Integration boundaries are drawn at service interfaces.
 *
 * Infrastructure:
 *   @EmbeddedKafka replaces the real Kafka broker. The bootstrapServersProperty
 *   injects the embedded broker address into spring.kafka.bootstrap-servers so all
 *   producer and consumer factory beans use it transparently.
 */
@SpringBootTest
@ActiveProfiles("consumer")
@EmbeddedKafka(
        partitions = 6,
        bootstrapServersProperty = "spring.kafka.bootstrap-servers",
        topics = {"doc-events", "doc-events-dlq"}
)
@TestPropertySource(properties = {
        "spring.kafka.consumer.auto-offset-reset=earliest",
        // No web server needed in tests — actuator port is irrelevant here
        "spring.main.web-application-type=none",
        // Prevent KafkaAdmin from altering the embedded topics (they already exist
        // with the correct partition count — altering them causes startup timing issues)
        "spring.kafka.admin.auto-create=false"
})
@DirtiesContext  // reset Kafka offsets between test classes
class IngestionConsumerIntegrationTest {

    @Autowired
    private KafkaTemplate<String, DocEvent> kafkaTemplate;

    /*
     * Mock IngestionService so we can assert it was called with the correct event.
     * Also prevents real Redis connections — DeduplicationService is never instantiated
     * because IngestionService (which depends on it) is mocked at the bean level.
     */
    @MockBean
    private IngestionService ingestionService;

    /*
     * Mock the DLQ template to prevent it from trying to connect to a real Kafka broker
     * for the DLQ topic (which exists in the embedded broker, but we want no DLQ calls).
     */
    @MockBean(name = "dlqKafkaTemplate")
    private KafkaTemplate<Object, Object> dlqKafkaTemplate;

    /*
     * Mock Phase 3 infrastructure beans so their @PostConstruct / startup calls
     * don't try to reach Qdrant, the embedding service, or Redis — none of which
     * exist in this embedded-Kafka integration test.
     * The transport-layer test (IngestionConsumer → IngestionService) doesn't need
     * these beans to be functional.
     */
    @MockBean
    private org.sandeep.streamingrag.service.QdrantService qdrantService;

    @MockBean
    private org.sandeep.streamingrag.client.EmbeddingClient embeddingClient;

    @MockBean
    private org.sandeep.streamingrag.service.TextChunker textChunker;

    private static final String TOPIC = "doc-events";

    // ------------------------------------------------------------------

    @Test
    @DisplayName("Published DocEvent is delivered to IngestionService with correct fields")
    void publishedEvent_isDeliveredToIngestionService() {
        DocEvent event = new DocEvent(
                "doc-integration-test-001",
                "integration-test",
                "Kafka KRaft eliminates ZooKeeper dependency.",
                Instant.now().toString(),
                DocOp.CREATE
        );

        kafkaTemplate.send(TOPIC, event.docId(), event);

        // Await up to 10 seconds for the listener to fire
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            ArgumentCaptor<DocEvent> eventCaptor = ArgumentCaptor.forClass(DocEvent.class);
            verify(ingestionService, atLeastOnce()).process(eventCaptor.capture(), any(Acknowledgment.class));
            DocEvent received = eventCaptor.getValue();
            assertThat(received.docId()).isEqualTo(event.docId());
            assertThat(received.op()).isEqualTo(DocOp.CREATE);
            assertThat(received.content()).isEqualTo(event.content());
        });
    }

    @Test
    @DisplayName("Two publishes of the same event both reach IngestionService (dedup is service-layer concern)")
    void sameEventPublishedTwice_ingestionServiceCalledTwice() {
        DocEvent event = new DocEvent(
                "doc-integration-dedup-002",
                "integration-test",
                "Vector databases use HNSW for approximate nearest neighbour search.",
                Instant.now().toString(),
                DocOp.CREATE
        );

        // Publish the same event twice — same doc_id → same partition → ordered delivery
        kafkaTemplate.send(TOPIC, event.docId(), event);
        kafkaTemplate.send(TOPIC, event.docId(), event);

        // Both calls must reach IngestionService.process(); the service (unit-tested separately)
        // decides whether to embed or skip based on the dedup hash check.
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                verify(ingestionService, times(2)).process(any(DocEvent.class), any(Acknowledgment.class))
        );
    }

    @Test
    @DisplayName("DELETE event is routed to IngestionService")
    void deleteEvent_isRoutedToIngestionService() {
        DocEvent deleteEvent = new DocEvent(
                "doc-integration-delete-003",
                "integration-test",
                "",
                Instant.now().toString(),
                DocOp.DELETE
        );

        kafkaTemplate.send(TOPIC, deleteEvent.docId(), deleteEvent);

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            ArgumentCaptor<DocEvent> captor = ArgumentCaptor.forClass(DocEvent.class);
            verify(ingestionService, atLeastOnce()).process(captor.capture(), any(Acknowledgment.class));
            assertThat(captor.getValue().op()).isEqualTo(DocOp.DELETE);
        });
    }
}
