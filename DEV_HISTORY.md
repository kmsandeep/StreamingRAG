# Development History — Streaming RAG

This document records what was built in each phase, the design decisions made at each step, the alternatives considered, and the bugs/issues encountered during development. It is written as a technical narrative rather than a changelog — the kind of context you need to defend choices in an interview or onboard a new contributor.

---

## Phase 1 — Infrastructure Skeleton + Producer

**Commit:** `65c1d1e` — *Phase 1: Infrastructure skeleton + Kafka producer*

### What was built

- **`docker-compose.yml`**: Single-file orchestration for Kafka (KRaft mode), Redis, Qdrant, Prometheus, Grafana, and app-profile-gated containers for the ingestion consumer, embedding service, and query API.
- **`DocEvent` / `DocOp`**: Wire schema as a Java record. Schema:
  ```json
  { "doc_id": "...", "source": "...", "content": "...", "timestamp": "ISO8601", "op": "CREATE|UPDATE|DELETE" }
  ```
- **`DocEventProducer`** (`@Profile("producer")`): `CommandLineRunner` that publishes 5 sample events (3 CREATE, 1 UPDATE, 1 DELETE) and exits. Partition key = `doc_id`.
- **`KafkaConfig`**: `ProducerFactory` with idempotent producer settings (`acks=all`, `enable.idempotence=true`), `KafkaTemplate<String, DocEvent>`, `NewTopic` beans for `doc-events` (6 partitions) and `doc-events-dlq` (1 partition), and a `dlqKafkaTemplate` for later use by the DLQ publisher.
- **`Dockerfile`**: Multi-stage build — `maven:3.9` build stage + `eclipse-temurin:17-jre-alpine` runtime. Non-root user (`appuser`) for security.
- **`embedding-service/main.py`**: FastAPI placeholder — `501 Not Implemented` on `/embed`, `200 OK` on `/health`.

### Design decisions

**KRaft mode (no ZooKeeper):** ZooKeeper is deprecated in Kafka 3.x and removed in 4.x. KRaft simplifies the deployment — one less service to manage, no ZK-related flaky startup dependencies. For a single-broker dev setup the combined broker+controller node is the standard approach. Production would use dedicated controller-only nodes to isolate controller elections from broker I/O.

**6 partitions for `doc-events`:** Chosen as a round number that allows up to 6 parallel consumer threads in the ingestion consumer group. It's large enough to demonstrate parallelism in a demo without being wasteful. The DLQ topic has 1 partition — failed events are low-volume and ordering within the DLQ doesn't matter.

**Partition key = `doc_id`:** All CREATE/UPDATE/DELETE events for a document are keyed the same way. Kafka's default murmur2 partitioner hashes the key to a consistent partition number, ensuring all operations for a document arrive at exactly one consumer in order. Without this guarantee, a DELETE published immediately after a CREATE could be consumed before the CREATE if they landed on different partitions — leaving stale vectors in Qdrant.

**`__TypeId__` headers disabled:** `JsonSerializer.ADD_TYPE_INFO_HEADERS = false` on the producer. This header embeds the Java class name in the Kafka message. Disabling it makes the wire format schema-neutral — other consumers (Python, Go) can read the topic without knowing the Java class hierarchy. The consumer must then explicitly configure `VALUE_DEFAULT_TYPE = DocEvent.class.getName()` so the deserializer knows what to instantiate.

**`acks=all` + `enable.idempotence=true`:** On a single-broker dev setup `acks=all` degrades to `acks=1` (only one in-sync replica). But configuring it correctly now means no changes are needed when moving to a replicated production cluster. Idempotent producer deduplicates retried records within a producer session at the broker level.

### Issues encountered

**`NewTopic` wrong import:** `NewTopic` lives in `org.apache.kafka.clients.admin.NewTopic`, not in any Spring Kafka package. Spring wraps it but does not provide its own type. First attempt imported from `org.springframework.kafka.config.NewTopic` which does not exist — compilation failed. Fixed immediately once identified.

**DLQ `KafkaTemplate` type inference:** `new DefaultKafkaProducerFactory<>(props, new StringSerializer(), new JsonSerializer<>())` fails Java type inference when the factory type parameters are `<Object, Object>`. The compiler can't infer that `JsonSerializer<>()` should be `JsonSerializer<Object>`. Fix: put `KEY_SERIALIZER_CLASS_CONFIG` and `VALUE_SERIALIZER_CLASS_CONFIG` into the props map and call the no-arg `new DefaultKafkaProducerFactory<>(props)` — no generic parameters needed.

---

## Phase 2 — Ingestion Consumer + Deduplication + Observability

**Commit:** `39f8e02` — *Phase 2: Ingestion consumer with Redis dedup + Prometheus/Grafana observability*

### What was built

- **`DeduplicationService`**: Computes `SHA-256(content)` and stores the hex digest in Redis under `dedup:{doc_id}`. `checkAndTrack()` returns `true` (new/changed → process) or `false` (unchanged → skip). For DELETE events, removes the Redis key so a future CREATE is not wrongly skipped.
- **`KafkaConsumerConfig`**: `ConsumerFactory` with `ErrorHandlingDeserializer` wrapping `JsonDeserializer`, `ConcurrentKafkaListenerContainerFactory` with `AckMode.MANUAL_IMMEDIATE`, `DefaultErrorHandler` with `FixedBackOff(1s, 3 retries)` routing exhausted records to `doc-events-dlq`.
- **`IngestionConsumer`** (`@Profile("consumer")`): `@KafkaListener` on `doc-events`. Null-checks the deserialized event before delegating to `IngestionService` (protects against poison-pill deserialization failures).
- **`IngestionService`** (Phase 2 stub): Routes by `DocOp`. CREATE/UPDATE → dedup → logs `[WOULD-EMBED]` or `[SKIP-DUP]`. DELETE → logs `[WOULD-DELETE-CHUNKS]`. Micrometer `Counter` (`rag.events.processed`, tags: `op`, `result`) and `Timer` (`rag.ingestion.latency`) for index freshness tracking.
- **`DlqPublisher`**: Wraps `DeadLetterPublishingRecoverer`, always routing to `doc-events-dlq` regardless of the original topic.
- **`MetricsConfig`**: Constants class for all metric names and tag values — prevents typos in metric queries.
- **Prometheus + Grafana**: Added to `docker-compose.yml` base infra (not profile-gated — dashboards are always available). Grafana auto-provisions Prometheus as its default datasource.
- **Tests**: `DeduplicationServiceTest` (5 unit tests), `IngestionServiceTest` (5 unit tests), `IngestionConsumerIntegrationTest` (3 `@EmbeddedKafka` tests).

### Design decisions

**`AckMode.MANUAL_IMMEDIATE` (not `RECORD`):** `RECORD` auto-commits after each record and does not populate `Acknowledgment` as a listener parameter — using it with an `Acknowledgment` arg in the listener method causes `IllegalStateException: No Acknowledgment available` at runtime in Spring Kafka 3.x. `MANUAL_IMMEDIATE` was chosen over `MANUAL` because it commits the offset the instant `ack.acknowledge()` is called rather than batching to the next poll cycle — a JVM crash between processing and the next poll loses at most one record, not an entire batch.

**SHA-256 dedup (not SETNX / version counter):** A content hash cleanly answers "has anything changed?" without needing to track version numbers. `SETNX` (set-if-not-exists) would only catch the first insert, not re-delivery of the same CREATE event. The hash approach handles at-least-once re-delivery correctly — the second delivery of the same event produces the same hash, Redis returns the same value, and `checkAndTrack()` returns `false`. SHA-256 collision probability is negligible (2⁻⁶⁴).

**No TTL on Redis dedup keys:** A TTL would cause a doc to be re-embedded after expiry even if content hasn't changed. The correct lifecycle is: entry exists from first CREATE, updated on each UPDATE, removed on DELETE. This keeps Redis and Qdrant always consistent.

**`DeduplicationService.checkAndTrack()` is thread-safe without locks:** Kafka's partition-key guarantee (all events for a `doc_id` → same partition → same consumer thread) means two threads never race on the same key. If `doc_id` skew became a concern (hot documents), the same Redis GETSET operation is atomic on the Redis side anyway.

**Prometheus scrape (not Pushgateway):** The ingestion consumer is a long-lived daemon process. Prometheus's pull model is correct for persistent services — it polls `/actuator/prometheus` every 15 seconds. Pushgateway is designed for short-lived batch jobs that finish before Prometheus can scrape them.

**`IngestionService` initially uses `[WOULD-EMBED]` stubs:** Avoids coupling Phase 2 to a not-yet-built embedding service. The consumer can be run, dedup can be proven, and metrics verified — all without Phase 3 infrastructure running.

### Issues encountered

#### Issue 1: `AckMode.RECORD` + `Acknowledgment` parameter = silent infinite retry loop

**Root cause:** `KafkaConsumerConfig` initially used `AckMode.RECORD`. When a listener method declares `Acknowledgment ack` as a parameter, Spring Kafka 3.x requires the container to be in `MANUAL` or `MANUAL_IMMEDIATE` mode — otherwise `ack` is injected as `null`. In production code, calling `ack.acknowledge()` on a null reference throws `NullPointerException`. But the symptom was different and harder to trace:

1. Consumer received a message.
2. `IngestionService.process()` called `ack.acknowledge()` → `IllegalStateException: No Acknowledgment available`.
3. `DefaultErrorHandler` caught it, retried 3 times, then called `DlqPublisher`.
4. In the integration test, `dlqKafkaTemplate` was a Mockito mock with no stubs — `send()` returned `null` (Mockito default).
5. `DeadLetterPublishingRecoverer.publish()` called `sendResult.whenComplete(...)` → `NullPointerException` on the null `CompletableFuture`.
6. The recoverer caught the NPE, re-sought the partition to the last committed offset, and the consumer retried the same record indefinitely — an infinite seek-back loop.

**What made it hard to find:** The consumer was receiving messages (visible in Kafka logs), but `IngestionService` appeared to never be called (from the test's perspective). The retries and NPE chain all happened silently inside Spring Kafka's error handler infrastructure.

**Fix:** Changed `AckMode.RECORD` → `AckMode.MANUAL_IMMEDIATE` in `KafkaConsumerConfig`. One line change; all 13 tests passed immediately after.

**Lesson:** Always set `MANUAL_IMMEDIATE` when using `Acknowledgment` as a listener parameter. `RECORD` is for listener methods that don't need manual control. If a listener throws on `ack.acknowledge()`, the error handler will retry the record — and if the DLQ template mock returns null, that creates a secondary NPE that causes indefinite redelivery.

#### Issue 2: `@EmbeddedKafka` partition count mismatch with `KafkaAdmin`

**Root cause:** `@EmbeddedKafka(partitions = 1)` creates the embedded `doc-events` topic with 1 partition at test startup. `KafkaConfig.docEventsTopic()` declares a `NewTopic` bean with 6 partitions. When Spring Boot context starts for the integration test, `KafkaAdmin` picks up the `NewTopic` bean and tries to alter the embedded topic to 6 partitions mid-startup. This causes a timing race where the consumer listener binding may fail or messages sent before the topic is fully reconfigured are lost.

**Symptom:** `Awaitility` timeout — "zero interactions with `IngestionService` mock" across all 3 integration tests, even though the producer had successfully sent to the topic.

**Fix:** Two changes together:
1. `@EmbeddedKafka(partitions = 6)` — match what `NewTopic` expects so no alteration is needed.
2. `spring.kafka.admin.auto-create=false` in test properties — prevent `KafkaAdmin` from doing anything at test context startup.

**Why both?** Setting `partitions=6` alone doesn't prevent `KafkaAdmin` from calling `alterTopics()` (it still might, depending on timing). Disabling auto-create ensures `KafkaAdmin` is completely idle during tests. Both together are belt-and-suspenders.

#### Issue 3: `ErrorHandlingDeserializer` method-call config ignored

**Root cause:** `ErrorHandlingDeserializer<DocEvent>` was initially configured with method calls:
```java
new ErrorHandlingDeserializer<>(new JsonDeserializer<>(DocEvent.class))
```
And additional settings via `JsonDeserializer.trustedPackages(...)`, `JsonDeserializer.addTrustedPackages(...)`.

`ErrorHandlingDeserializer.configure(Map<String, ?> props, boolean isKey)` is called by Kafka's consumer setup machinery. It calls `delegate.configure(props, isKey)` on the inner deserializer — **which overwrites any prior method-call configuration with whatever is in the props map**. If the props map doesn't contain `VALUE_DEFAULT_TYPE` and `TRUSTED_PACKAGES`, the JSON deserializer won't know what class to instantiate and will reject all messages.

**Fix:** Set all deserializer configuration exclusively via the properties map:
```java
props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, DocEvent.class.getName());
props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, "false");
props.put(JsonDeserializer.TRUSTED_PACKAGES, "org.sandeep.streamingrag.model");
```
Never mix method-call and props-map configuration for `ErrorHandlingDeserializer`.

#### Issue 4: Mockito `UnnecessaryStubbingException` in `DeduplicationServiceTest`

`@BeforeEach` had a `when(stringRedisTemplate.opsForValue()).thenReturn(valueOps)` stub. One test method didn't call `opsForValue()` (it tested the SHA-256 determinism path without Redis interaction). Mockito's strict mode (default in `MockitoExtension`) treats unused stubs as errors.

**Fix:** Moved the stub into the individual test methods that require it, removing it from `@BeforeEach`. This also made each test self-documenting about its dependencies.

---

## Phase 3 — Chunking + Embedding Pipeline → Qdrant

**Commit:** `8573c59` — *Phase 3: Chunking + embedding pipeline → Qdrant (bge-small)*

### What was built

- **`TextChunker`**: Word-boundary–aware sliding-window splitter. Configurable `chunker.chunk-size-chars` (default 2000 ≈ 500 tokens at 4 chars/token) and `chunker.overlap-chars` (default 200 ≈ 50 tokens). Produces `Chunk` records with `chunkId = "{doc_id}_{chunkIndex}"`.
- **`EmbeddingClient`**: `RestTemplate`-based HTTP client. Batch-POSTs a `List<Chunk>` to the Python service's `/embed` endpoint. Throws `EmbeddingServiceException` (unchecked) on any HTTP or network failure — this propagates to Spring Kafka's `DefaultErrorHandler` for retry.
- **`QdrantService`**: REST client for Qdrant's collections and points API. `@PostConstruct createCollectionIfAbsent()` creates the `doc-chunks` collection on consumer startup (idempotent — catches 409 Conflict). `upsertChunks()` uses `PUT /points?wait=true` — `wait=true` makes the call block until Qdrant has indexed the points, so vectors are queryable before the method returns. `deleteByDocId()` uses Qdrant's payload filter API to remove all points where `payload.doc_id == value`.
- **`IngestionService`** (Phase 3 wired): CREATE/UPDATE → dedup → `deleteByDocId` (no-op if new; tombstones old chunks if update) → chunk → embed → upsert. DELETE → `deleteByDocId` + clear Redis dedup key. Concurrency increased to 3 consumer threads.
- **Python `embedding-service/main.py`**: Replaced 501 stub. FastAPI with `lifespan` context manager loading `BAAI/bge-small-en-v1.5` at startup via `sentence-transformers`. Applies L2 normalization (`normalize_embeddings=True`). Exposes `/embed`, `/health`, and `/metrics` (Prometheus via `prometheus-fastapi-instrumentator`). Model is pre-downloaded into the Docker image layer to avoid 134 MB download on every container restart.
- **`RestTemplateConfig`**: `RestTemplate` bean with 5 s connect timeout and 60 s read timeout. The 60 s read timeout is chosen to accommodate slow first-call embedding (model may need warm-up JIT) without prematurely failing.
- **DTOs**: `ChunkInput`, `ChunkEmbedding`, `EmbedRequest`, `EmbedResponse` — typed request/response objects for the embedding service HTTP contract.
- **Tests**: `TextChunkerTest` (7 cases), `EmbeddingClientTest` (4 cases, `MockRestServiceServer`), `QdrantServiceTest` (5 cases, `MockRestServiceServer` + Mockito). `IngestionServiceTest` fully rewritten for the new 5-dependency constructor. `IngestionConsumerIntegrationTest` updated with `@MockBean` for Phase 3 infrastructure beans.

### Design decisions

**bge-small over OpenAI `text-embedding-3-small`:** bge-small runs locally — no API key, no cost, no network dependency for the embedding step. At 384 dimensions it is smaller than OpenAI's 1536-dim model, but for a portfolio demo the semantic quality is sufficient. The architecture is model-agnostic; switching to OpenAI requires only changing `EmbeddingClient` and the Python service — the rest of the pipeline is unchanged.

**REST over gRPC for Qdrant:** The Qdrant gRPC Java client adds ~30 JARs to the classpath and requires Protobuf/gRPC plugin setup in Maven. REST achieves the same throughput at our ingestion rate (<10k docs/hour) and is debuggable with plain `curl`. No new Maven dependencies are needed — `RestTemplate` is already provided by `spring-web`.

**`?wait=true` on Qdrant upsert/delete:** Qdrant's default async mode returns immediately and indexes in the background. `wait=true` makes the API call block until the operation is durable. This is essential for `wait=true` on delete before re-embed: without it, the delete might not have propagated when the new upsert arrives, leaving both old and new chunks in the index simultaneously.

**UPDATE = tombstone-and-reinsert (not diff):** When content changes, all existing chunks are deleted and the document is re-chunked and re-embedded from scratch. Alternative: compute which chunks changed and only re-embed those. This was rejected because chunk boundaries shift when content is inserted or deleted — a paragraph added in the middle re-numbers every subsequent chunk index. Diffing would require complex partial overlap matching and ID re-numbering, and could miss semantic shifts that span boundaries. Tombstone-and-reinsert is simpler, correct, and idempotent.

**Deterministic UUID for Qdrant point IDs:** Qdrant requires UUID point IDs, not arbitrary strings. `UUID.nameUUIDFromBytes(chunkId.getBytes(UTF_8))` maps any string to a stable UUID — the same `doc-001_0` always produces the same UUID. This makes `PUT /points` (upsert semantics) truly idempotent: re-processing the same event overwrites the existing point rather than accumulating duplicates. Without this, at-least-once delivery from Kafka would cause duplicate vectors.

**L2 normalization on embeddings:** `bge-small-en-v1.5` is trained with cosine similarity. After L2 normalization, cosine similarity equals dot-product. Qdrant's HNSW index uses SIMD dot-product arithmetic internally — normalized vectors allow maximum throughput with no semantic cost. Applied in Python via `normalize_embeddings=True` so the Java side never has to handle normalization.

**bge-small pre-downloaded in Docker image layer:** The model is ~134 MB. If downloaded at container startup, a fresh `docker compose up` would stall for 1–2 minutes waiting for the model. Pre-downloading in the `Dockerfile` (via a `RUN python -c "from sentence_transformers import SentenceTransformer; SentenceTransformer('BAAI/bge-small-en-v1.5')"` step) bakes the model into the image layer. A `bge-model-cache` Docker volume then preserves the model across `docker compose up/down` cycles so subsequent starts load in ~5 seconds instead of re-downloading.

**Consumer concurrency 1 → 3:** Phase 2 used `concurrency=1` — single-threaded for simplicity while the embedding step was a log stub. Phase 3 adds real HTTP calls to the embedding service and Qdrant; a single thread would serialize these I/O-bound operations. Concurrency=3 means up to 3 partitions are consumed in parallel. Setting it to 6 (= partition count) was considered but rejected: with 6 threads all making concurrent HTTP calls to the single-instance Python service, the embedding service would be the bottleneck and the extra threads would just queue up.

### Issues encountered

#### Issue 1: `IngestionServiceTest` broken after Phase 3 wiring

`IngestionService`'s constructor changed from 2 arguments (`DeduplicationService`, `MeterRegistry`) to 5 (`DeduplicationService`, `TextChunker`, `EmbeddingClient`, `QdrantService`, `MeterRegistry`). The existing unit tests instantiated it directly with the old 2-arg constructor — compilation failed.

The tests also asserted `[WOULD-EMBED]` and `[WOULD-DELETE-CHUNKS]` log output that no longer exists. Fully rewrote `IngestionServiceTest` to mock all 4 service dependencies, verify the correct call sequence (e.g. `deleteByDocId` before `upsertChunks` on UPDATE), and assert counter values.

#### Issue 2: `QdrantService` `@PostConstruct` breaks `IngestionConsumerIntegrationTest`

`QdrantService.createCollectionIfAbsent()` is annotated `@PostConstruct` — it fires when the Spring context initialises the bean and tries to contact Qdrant at `http://qdrant:6333`. In the `@EmbeddedKafka` integration test, there is no running Qdrant instance, so this HTTP call throws a connection-refused exception.

**Fix:** Added `@MockBean QdrantService`, `@MockBean EmbeddingClient`, and `@MockBean TextChunker` to `IngestionConsumerIntegrationTest`. Since `IngestionService` itself is already `@MockBean` (the test only checks the transport layer: consumer → service), these beans are never actually called — the mocks just prevent Spring from instantiating real beans that make network calls at startup.

#### Issue 3: `TextChunker` short-document bug — spurious second chunk

**Root cause:** When input text is shorter than `chunkSizeChars`, `end` is set to `text.length()` and one correct chunk is produced. The bug: the loop then computed `nextStart = end - overlapChars = 33 - 20 = 13`, which is greater than `start (0)`, so the degenerate guard (`if nextStart <= start`) did not fire. The loop ran again from position 13, producing a second chunk containing only the tail of the original text.

**Symptom:** `TextChunkerTest.shortContent_singleChunk` failed:
```
Expected size: 1 but was: 2 in:
[Chunk[chunkId=doc-1_0, ..., text=Kafka KRaft eliminates ZooKeeper., ...],
 Chunk[chunkId=doc-1_1, ..., text=liminates ZooKeeper., ...]]
```

**Fix:** Added an explicit break at the end of the loop body when `end >= text.length()`:
```java
if (end >= text.length()) {
    break;
}
```
This is the correct termination condition — if we consumed to the end of the text, there is nothing more to chunk regardless of the overlap arithmetic. Also replaced the old degenerate guard with a cleaner `Math.max(end - overlapChars, start + 1)` to guarantee forward progress in all other cases.

**Why this matters:** Text shorter than the chunk size is a common case — short documents, metadata-only events, single-sentence records. A chunker that silently produces duplicate chunks for short documents would result in duplicate embeddings and inflated retrieval scores. This was caught by the unit test before it could affect production behaviour.

#### Issue 4: `QdrantServiceTest` `UnnecessaryStubbingException`

`setUp()` stubbed `qdrantConfig.getBaseUrl()` and `qdrantConfig.getCollection()` for every test. One test — `upsertEmptyChunks_noHttpCall` — never actually calls the Qdrant URL because `upsertChunks` with an empty list exits early. Mockito strict mode flagged the unused stubs as an error.

**Fix:** Added `@MockitoSettings(strictness = Strictness.LENIENT)` to `QdrantServiceTest`. This is the correct solution when a `@BeforeEach` stub is legitimately needed by most tests but not all — changing strictness at the class level is preferable to duplicating the stub in every individual test.

---

## Test Suite Summary

| Test class | Tests | Scope | Tools |
|---|---|---|---|
| `DeduplicationServiceTest` | 5 | Unit | Mockito, `StringRedisTemplate` mock |
| `IngestionServiceTest` | 5 | Unit | Mockito, `SimpleMeterRegistry` |
| `TextChunkerTest` | 7 | Unit | Pure Java, reflection for `@Value` fields |
| `EmbeddingClientTest` | 4 | Unit | `MockRestServiceServer` |
| `QdrantServiceTest` | 5 | Unit | `MockRestServiceServer`, Mockito |
| `IngestionConsumerIntegrationTest` | 3 | Integration | `@EmbeddedKafka`, `@SpringBootTest`, `@MockBean` |
| **Total** | **29** | | |

All 29 tests pass as of Phase 3 commit `8573c59`.

---

## What's Next

### Phase 4 — Query API + LLM Integration

`POST /query {"question":"..."}` → embed question → Qdrant top-k search → construct prompt with retrieved chunks → Claude (Anthropic) API → return structured JSON:

```json
{
  "answer": "...",
  "sources": [
    { "doc_id": "...", "source": "...", "chunk_index": 0, "score": 0.87 }
  ]
}
```

Key decisions pending:
- Same JAR as the ingestion consumer (`query-api` Spring profile) vs a separate Maven module. Recommendation: same JAR, different profile — simpler Docker Compose, shared model classes, no inter-module dependency wiring needed at this scale.
- `k` for vector search: start with 5, expose as configurable property.
- Claude model: `claude-3-haiku-20240307` for low latency and cost; upgrade to `claude-3-5-sonnet` if answer quality is insufficient.

### Phase 5 — Resilience & Freshness Demo

Script demonstrating:
1. Publish doc → query it within seconds (freshness proof)
2. Kill embedding service → consumer lag grows
3. Restart embedding service → lag drains, no events lost
4. DLQ behaviour when a doc repeatedly fails

### Phase 6 — Observability, Eval Set, Final Polish

- Grafana dashboard JSON (importable, not manual setup)
- Golden Q&A eval set + `precision@5` script
- Consumer lag metric in Prometheus (via Kafka JMX or `kafka_consumer_lag_sum` from a JMX exporter)
