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

## Phase 3 — Post-commit Integration Fixes

**Status:** Uncommitted (working directory). Discovered during first full end-to-end run against real Docker Compose infrastructure.

### Issue 1: Qdrant v1.9 image caused 400 errors on `PUT /collections/{name}`

**Symptom:** Consumer started but `createCollectionIfAbsent()` threw `400 Bad Request` — the collection was never created, so every upsert call failed with `404 Not Found`.

**Root cause:** The `qdrant/qdrant:v1.9.0` image in docker-compose.yml was the version targeted during Phase 3 design, but the locally pulled image resolved to a release with stricter request parsing. The `createCollection()` call used `restTemplate.put(url, body)` where `body` was a `Map<String, Object>`. Spring's `RestTemplate` serializes `Map` bodies as `application/x-www-form-urlencoded` when no explicit content type is set, not as JSON. Qdrant rejected it with 400.

**Fix:** Two changes together:
1. Upgraded Qdrant to `v1.19.0` — the current stable release — to avoid running on a potentially buggy intermediate version.
2. Changed `createCollection()` to use `restTemplate.exchange(url, HttpMethod.PUT, jsonEntity(body), Map.class)` where `jsonEntity()` wraps a raw JSON string with explicit `Content-Type: application/json`. This guarantees the correct wire format regardless of RestTemplate's content-negotiation heuristics.

**Lesson:** Never pass `Map` bodies to `restTemplate.put()` or `postForEntity()` when the target API expects JSON. RestTemplate's content-type inference for `Map` is unreliable. Use `HttpEntity<String>` with an explicit `Content-Type: application/json` header, or switch to `WebClient`.

### Issue 2: Qdrant points upsert 400 — wrong request schema (PointsList vs PointsBatch)

**Symptom:** `upsertChunks()` received `400 Bad Request` with a Qdrant error body: `"missing field 'ids' at line 1"`.

**Root cause:** The Phase 3 implementation sent:
```json
{ "points": [ {"id": "uuid", "vector": [...], "payload": {...}} ] }
```
This is Qdrant's `PointsList` format. Qdrant's REST router maps `PUT /collections/{name}/points` to the `UpsertPoints` handler which can accept either `PointsList` or `PointsBatch`. With the `PointsBatch` parser active, the outer `points` key is not recognized and the required `ids` array at the batch level is reported missing.

**Fix:** Switched to the `PointsBatch` format with parallel arrays:
```json
{
  "batch": {
    "ids":      ["uuid1", "uuid2"],
    "vectors":  [[...], [...]],
    "payloads": [{...}, {...}]
  }
}
```
This is more efficient (avoids per-point JSON object nesting) and unambiguous to the Qdrant parser. Also changed `postForEntity` → `restTemplate.exchange(url, HttpMethod.PUT, ...)` since upsert is semantically a PUT (idempotent write), not a POST.

### Issue 3: Python DTO field `chunk_id` vs Java `chunkId` — silent null on deserialization

**Symptom:** Vectors were upserted to Qdrant but all had empty payloads. The `vectorMap` lookup in `upsertChunks()` always missed — no chunk IDs matched — so the parallel arrays were empty and nothing was written.

**Root cause:** The Python `ChunkEmbedding` model used `chunk_id: str` (snake_case). Jackson (Java) maps `chunkId` → JSON field `chunkId` by default. When the embedding service responded with `"chunk_id": "doc-001_0"`, Jackson found no matching field on the Java `ChunkEmbedding` record (which has `chunkId()`) and silently ignored it — deserialized value was `null`. The `vectorMap` was built with `null` keys; `vectorMap.containsKey(c.chunkId())` always returned `false`.

**Fix:** Renamed Python DTOs from `chunk_id` → `chunkId` in both `ChunkInput` and `ChunkEmbedding` in `embedding-service/main.py`. The Python–Java boundary must use identical JSON field names. No `@JsonProperty` annotation was added to the Java record to keep the code minimal; instead the Python service now matches Java's naming convention.

**Alternative considered:** Add `@JsonProperty("chunk_id")` to the Java record. Rejected — it forces the Java side to carry the Python convention. Since we own both sides, it is cleaner to align them at the canonical name.

### Issue 4: `QdrantServiceTest` hardcoded UUID mismatch after `chunkId` fix

**Symptom:** `QdrantServiceTest.upsertChunks_callsCorrectEndpoint` failed with:
```
batch.ids[] Expected: 9ef1a0be-... but none found
batch.ids[] Unexpected: 6713a479-...
```

**Root cause:** `UUID.nameUUIDFromBytes("doc-001_0".getBytes(UTF_8))` is deterministic but the previous test used a hardcoded UUID that was computed when the chunk ID format was different. After the `chunkId` rename and batch-format refactor, the UUID computation was unchanged but the test's expected JSON body was stale.

**Fix:** Recomputed the correct UUID for `"doc-001_0"` → `6713a479-3c4e-3166-bab7-64f1a905176e` and updated the hardcoded assertion. Also updated the test's `@DisplayName` to reflect the new batch format and HTTP method.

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

All 29 tests pass as of Phase 3 integration-fix changes. Phase 4 adds 20 more; see cumulative table at the bottom of this document.

---

## What's Next

### Phase 4 — Query API + LLM Integration *(now complete — see below)*

---

## Phase 4 — Query API + Ollama LLM + Python Package Restructure

**Commit:** `a235b29` — *Phase 4: Query API (POST /query) + Ollama LLM + Python package restructure*

### What was built

**Java (query-api profile):**

- **`QueryController`**: `POST /query` endpoint with `@Valid` request validation. Has explicit `MethodArgumentNotValidException` handler declared before the generic `Exception` handler — ordering matters (see bug postmortem below).
- **`QueryService`**: Full RAG pipeline — embed question → Qdrant top-k search → score filter → `PromptBuilder` → `OllamaClient` → `QueryResponse`. Hedges immediately (skips LLM) when no chunks exceed `query.min-score`.
- **`OllamaClient`**: `RestTemplate`-based client targeting Ollama's OpenAI-compatible `/v1/chat/completions` endpoint. Provider-agnostic — changing `OLLAMA_BASE_URL` + `OLLAMA_MODEL` switches LLM providers with no code change.
- **`PromptBuilder`**: Constructs grounded prompts with numbered context blocks. Caps context at `query.max-context-chars` (6000 chars ≈ 1500 tokens) to stay within `llama3.2:3b`'s 4096-token context window.
- **`QdrantService.searchByVector()`**: Added `POST /collections/{name}/points/search` — returns `List<ScoredPoint>` with payload deserialized into `docId`, `chunkId`, `chunkIndex`, `source`, `text`, `score`.
- **`OllamaConfig`**, **`QueryRequest/Response/Source`**, **`OllamaException`**, **`QueryException`**: Supporting config and DTOs.

**Python (embedding-service package restructure):**

Flat `main.py` replaced with a proper Python package under `src/embedding_service/`:

| Module | Responsibility |
|---|---|
| `app.py` | App factory + `lifespan` context manager that loads `ModelService` into `app.state` |
| `core/config.py` | `pydantic-settings` `Settings` singleton — typed env var binding |
| `core/logging.py` | Structured log format setup |
| `api/routes.py` | `APIRouter`: `/health`, `/embed` endpoints |
| `schemas/embed.py` | `EmbedRequest`/`EmbedResponse` with field validator |
| `schemas/health.py` | `HealthResponse` |
| `services/model_service.py` | `ModelService`: load `SentenceTransformer`, `encode_batch()`, `dimension` |
| `observability/metrics.py` | `prometheus-fastapi-instrumentator` wiring |

`pyproject.toml` replaces `requirements.txt`. 9 pytest tests.

**Docker Compose:**
- Added `ollama` service (port 11434), `ollama-init` sidecar (pulls `llama3.2:3b` once on first start), `ollama-data` volume.
- `query-api` service uses `OLLAMA_BASE_URL`/`OLLAMA_MODEL` (not `ANTHROPIC_API_KEY`).

### Design decisions

**Ollama over Anthropic/OpenAI:**
No API key, no cost, fully reproducible on any machine with Docker. `llama3.2:3b` is ~2 GB and runs on CPU-only hardware. `OllamaClient` uses the OpenAI-compatible `/v1/chat/completions` schema — switching to OpenAI, Groq, or Together AI requires only env var changes. This is the correct abstraction boundary.

**Hedging when no relevant context:**
`QueryService` returns a static hedged answer (`"I don't have enough information..."`) without calling Ollama when Qdrant returns zero relevant chunks. Calling the LLM with empty context causes hallucination — the model fabricates plausible-sounding but unsupported answers. The hedge is auditable: `sources: []` signals no grounding. This is not a fallback — it is the correct behavior.

**`ModelService` in `app.state` (not module global):**
The original flat `main.py` stored the loaded model as a module-level global. This made test injection impossible without patching module internals. Storing the model in `app.state` allows `TestClient` fixtures to inject a `MockModelService` via `app.state.model_service` assignment before the first request — clean dependency injection in tests.

**Same JAR, different profiles:**
`ingestion-consumer` and `query-api` are the same Spring Boot JAR, activated by different Spring profiles. They share `DocEvent`, `Chunk`, `EmbeddingClient`, and `QdrantService` classes. This avoids inter-module dependency wiring and keeps the project simple for a portfolio piece. In production, splitting them into separate services would isolate deployments and enable independent scaling — a valid future step.

### Issues encountered

**`spring-boot-starter-validation` missing:**
`@NotBlank` and `@Size` on `QueryRequest` compiled correctly but threw `javax.validation.ValidationException: HV000183` at runtime — no validator was found. Spring Boot does not pull in Hibernate Validator by default; it requires `spring-boot-starter-validation` explicitly. Added to `pom.xml`.

**`@ExceptionHandler` ordering — generic handler intercepts 400:**
Initial `QueryController` had `@ExceptionHandler(Exception.class)` as the only handler. Spring MVC's `MethodArgumentNotValidException` (triggered by `@Valid`) is a subclass of `Exception`, so the generic handler caught it and returned 500 instead of 400. Fix: added an explicit `@ExceptionHandler(MethodArgumentNotValidException.class)` handler declared *before* the generic one in the class body. Spring resolves `@ExceptionHandler` methods by specificity in declaration order.

**`AssertJ` `.or()` chain on `AbstractStringAssert`:**
`assertThat(answer).contains("384").or().contains("dimensions")` does not compile — `AbstractStringAssert` has no `.or()` method. AssertJ's `.or()` is on `AbstractBooleanAssert`. Fix: replaced with `.containsAnyOf("384", "dimensions")`.

**Stale `target/` class files:**
After a failed mid-compile state, `mvn test` produced `NoClassDefFoundError` on a class that existed in source. Fix: `mvn clean test` — always clean when class loading errors appear after partial compilation.

### Test suite (Phase 4 additions)

| Test class | Tests | Scope |
|---|---|---|
| `QueryControllerTest` | 7 | `@WebMvcTest` — 200, 400, 502, 500 paths |
| `QueryServiceTest` | 5 | Unit — embed→search→LLM pipeline, hedging |
| `PromptBuilderTest` | 5 | Unit — context budget, numbered blocks |
| `OllamaClientTest` | 3 | Unit — `MockRestServiceServer` |
| **Total (cumulative)** | **49** | |

---

## Phase 5 — Resilience & Freshness Demo

**Commit:** See next commit after Phase 4.

### What was built

- **`DemoProducer`** (`@Profile("demo")`): `CommandLineRunner` that publishes `--demo.doc-count` events with prefix `--demo.prefix`. Eight content templates covering distinct technical topics from this project — each template embeds `{DOC_ID}` verbatim so vector search can retrieve the exact document. Round-robin template selection ensures well-separated embedding vectors.
- **`demo.sh`**: Bash script (WSL / Git Bash / Linux / macOS). Six steps: preflight → freshness proof → stop consumer → publish during outage → show lag → restart consumer → poll until lag=0 → no-data-loss query. Asserts on source count to detect hedged vs grounded answers.
- **`demo.ps1`**: PowerShell equivalent for Windows hosts. Same 6-step structure using `Invoke-RestMethod` + `docker compose` commands.
- **`application.yml` demo profile**: `web-application-type: none` + `demo.doc-count`/`demo.prefix` properties with defaults.

### Design decisions

**Stop ingestion-consumer (not embedding-service) for the outage demo:**
The original spec said "kill the embedding service." However, with the current error handling (`DefaultErrorHandler` with `FixedBackOff(1s, 3 retries)` + `DeadLetterPublishingRecoverer`), killing the embedding service causes failed events to be routed to DLQ after 3 retries — offsets are committed and Kafka lag stays near zero. This would not demonstrate lag growth.

Stopping the *ingestion consumer* container is the correct approach for showing Kafka-level lag: with no consumer running, events accumulate as uncommitted offset positions (`LOG-END-OFFSET` grows while `CURRENT-OFFSET` stays fixed). When the consumer restarts, it reads from the last committed offset and processes all buffered events. This is also the more important resilience property to demonstrate for a Kafka-centric system — it proves the event log is a durable buffer that survives consumer failures.

The DLQ-based recovery (embedding service outage → DLQ → manual replay) is a different and complementary resilience property, documented in `DEV_HISTORY.md` as a follow-up.

**Freshness detection via `sources.length > 0`:**
The poll loop checks `response.sources.length` rather than parsing the LLM answer text. A grounded answer always has at least one source citation. The hedged answer has `sources: []`. This is a binary, reliable signal — no fragile text matching needed.

**8 distinct content templates:**
Each template covers a real architectural component of this project (Kafka KRaft, Redis dedup, Qdrant HNSW, Spring Kafka consumer config, event sourcing, RAG pipeline, Docker Compose, Micrometer). Using project-internal topics ensures the pre-trained `bge-small` model has seen related vocabulary, producing high-quality embeddings and making the demo queries reliably non-hedged.

---

## Cumulative Test Suite

| Test class | Tests | Phase |
|---|---|---|
| `DeduplicationServiceTest` | 5 | Phase 2 |
| `IngestionServiceTest` | 5 | Phase 2 |
| `IngestionConsumerIntegrationTest` | 3 | Phase 2 |
| `TextChunkerTest` | 7 | Phase 3 |
| `EmbeddingClientTest` | 4 | Phase 3 |
| `QdrantServiceTest` | 5 | Phase 3 |
| `QueryControllerTest` | 7 | Phase 4 |
| `QueryServiceTest` | 5 | Phase 4 |
| `PromptBuilderTest` | 5 | Phase 4 |
| `OllamaClientTest` | 3 | Phase 4 |
| **Total** | **49** | |

---

## What's Next

### Phase 6 — Observability, Eval Set, Final Polish

- Grafana dashboard JSON (importable, not manual setup)
- Golden Q&A eval set + `precision@5` script
- Consumer lag metric in Prometheus (via Kafka JMX exporter or Micrometer Kafka binder)
- `README.md` final polish with architecture diagram and design decision write-up for interview prep
