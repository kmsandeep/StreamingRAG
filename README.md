# Streaming RAG

A **Streaming RAG (Retrieval-Augmented Generation)** system where the knowledge base is continuously updated from a Kafka event stream. Queries retrieve against near-real-time data — no batch reloads.

**Portfolio focus:** demonstrates continuous ingestion, at-least-once delivery with idempotency, and recovery from consumer outages without data loss.

---

## Architecture

```
Data Sources ──► Kafka topic "doc-events" (key=doc_id)
                       │
                ┌──────▼──────────┐
                │ Ingestion        │  Spring Boot, consumer group "rag-ingest"
                │ Consumer (Java)  │  Phase 2
                └──────┬──────────┘
                       │ SHA-256 dedup check
                  Redis │ (doc_id → content_hash)
                       │
                ┌──────▼──────────┐
                │ Chunker (Java)   │  ~500 token chunks, 50-token overlap  Phase 3
                └──────┬──────────┘
                       │
                ┌──────▼──────────┐
                │ Embedding Svc    │  Python/FastAPI, bge-small or OpenAI  Phase 3
                │ (Python)         │
                └──────┬──────────┘
                       │ upsert by chunk_id
                ┌──────▼──────────┐
                │ Qdrant           │  Vector DB, HNSW index
                └─────────────────┘

Query API (Phase 4):
  POST /query {"question":"..."}
    → embed question
    → vector search top-5
    → construct prompt + retrieved chunks
    → Claude API
    → {"answer":"...", "sources":[...], "scores":[...]}

Dead-letter: doc-events-dlq (events that fail after retries)
Observability: Micrometer + Prometheus + Grafana (Phase 6)
```

---

## Tech Stack

| Layer | Choice | Rationale |
|---|---|---|
| Event backbone | Kafka 3.7, KRaft mode | No ZooKeeper; single combined broker+controller for dev |
| Ingestion consumer | Java 17, Spring Boot 3.2, Spring Kafka | Strong type system, mature Kafka client |
| Chunking | Java (custom splitter) | Configurable overlap, chunk_id = `{doc_id}_{index}` |
| Embedding service | Python 3.11, FastAPI | `sentence-transformers` (bge-small) or OpenAI API |
| Vector DB | Qdrant v1.9 | Purpose-built HNSW, filtered search, native upsert by ID |
| Dedup / version tracking | Redis 7 | Sub-ms O(1) hash lookup; ~32 bytes per doc |
| Query API | Java Spring Boot | Shared JAR, different Spring profile |
| LLM | Anthropic Claude (claude-3-haiku) | Structured JSON output with citations |
| Observability | Micrometer + Prometheus + Grafana | Phase 6 |
| Orchestration | Docker Compose (single file) | All services networked; profile-gated app containers |

---

## Phase Status

| Phase | Description | Status |
|---|---|---|
| **1** | Infrastructure skeleton (Kafka KRaft, Redis, Qdrant) + producer | ✅ Done |
| **2** | Ingestion consumer with SHA-256 dedup + Prometheus/Grafana | ✅ Done |
| **3** | Chunking + embedding pipeline → Qdrant | ✅ Done |
| **4** | Query API + LLM integration | 🔜 Next |
| **5** | Resilience & freshness demo | 🔜 |
| **6** | Observability, eval set, final README | 🔜 |

---

## Phase 3 — Chunking + Embedding Pipeline → Qdrant

### What was built

- **`TextChunker`**: Word-boundary–aware sliding-window splitter. Configurable `chunker.chunk-size-chars` (default 2000 ≈ 500 tokens) and `chunker.overlap-chars` (default 200 ≈ 50 tokens). Chunk IDs are `{doc_id}_{index}` — deterministic, meaning the same document always produces identical IDs.
- **`EmbeddingClient`**: HTTP client (RestTemplate) that batch-POSTs chunks to the Python embedding service at `/embed`. Throws `EmbeddingServiceException` (unchecked) on any HTTP/network failure so the consumer's retry/DLQ path is triggered.
- **`QdrantService`**: REST client for Qdrant. `@PostConstruct` creates the collection if absent (safe to call multiple times). `upsertChunks` uses `PUT /collections/{name}/points?wait=true` — `wait=true` makes the call synchronous so vectors are queryable before the method returns. `deleteByDocId` uses Qdrant's payload filter API to remove all points with matching `doc_id`.
- **`IngestionService`** (Phase 3 wiring): CREATE → dedup → deleteByDocId (no-op if new) → chunk → embed → upsert. UPDATE → dedup → deleteByDocId (tombstone old chunks) → chunk → embed → upsert. DELETE → deleteByDocId → clear Redis dedup key.
- **Python embedding service** (`embedding-service/`): FastAPI, loads `BAAI/bge-small-en-v1.5` at startup (locally — no API key needed). Applies L2 normalization so cosine similarity == dot-product in Qdrant. Prometheus metrics exposed at `/metrics`.

### Running Phase 3 end-to-end

#### 1. Start all services (infra + app)

```bash
# Build and start everything (first run downloads bge-small model — ~130 MB, takes ~2 min)
docker compose --profile app build
docker compose --profile app up -d

# Check the embedding service is ready (model loading takes ~60 s on first start)
docker compose logs -f embedding-service
# Ready when you see: INFO: Application startup complete.
```

#### 2. Publish test documents

```bash
mvn package -DskipTests

# Publish the 5 sample events (3 CREATE, 1 UPDATE, 1 DELETE)
java -jar target/streaming-rag-*.jar --spring.profiles.active=producer \
  --kafka.bootstrap-servers=localhost:29092
```

#### 3. Verify documents are in Qdrant

```bash
# Total points in collection
curl -s http://localhost:6333/collections/doc-chunks/points/count | jq .

# List first 5 points with their doc_id payload
curl -s "http://localhost:6333/collections/doc-chunks/points/scroll?limit=5" \
  | jq '.result.points[].payload.doc_id'
```

Expected: 3 documents × ~1-3 chunks each = 3–9 points (DELETE removes `doc-deprecated-004`; UPDATE re-embeds `doc-kafka-kraft-001`).

#### 4. Verify UPDATE replaces chunks

```bash
# Publish same doc with updated content
curl -X POST http://localhost:8001/embed \
  -H "Content-Type: application/json" \
  -d '{"chunks":[{"chunk_id":"test","text":"New content for the doc"}]}'

# Then query Qdrant — old chunks for doc-kafka-kraft-001 should be gone, new ones present
curl -s "http://localhost:6333/collections/doc-chunks/points/scroll?limit=20" \
  | jq '[.result.points[] | select(.payload.doc_id == "doc-kafka-kraft-001") | .payload.chunk_index]'
```

#### 5. Inspect embedding service metrics

```bash
# Prometheus metrics (scrape endpoint)
curl -s http://localhost:8001/metrics | grep embedding

# JSON health
curl -s http://localhost:8001/health
```

### Design decision: deterministic UUID for Qdrant point IDs

Qdrant requires UUID point IDs. We derive them via `UUID.nameUUIDFromBytes(chunkId.getBytes(UTF-8))` — the same `doc-001_0` string always maps to the same UUID. This makes upserts idempotent: re-processing the same event (due to Kafka at-least-once delivery) overwrites the existing point rather than inserting a duplicate. Without this, repeated processing would accumulate stale duplicate vectors.

### Design decision: L2 normalization on bge-small

`bge-small-en-v1.5` is trained with cosine similarity. After L2 normalization (applied in the Python service), cosine similarity == dot-product. Qdrant's `Distance.COSINE` collection type handles this correctly, and the HNSW index uses SIMD-accelerated dot-product arithmetic for maximum throughput.

### Design decision: REST over gRPC for Qdrant

The Qdrant gRPC Java client adds ~30 JARs to the classpath and requires Protobuf/gRPC setup. The REST API achieves the same throughput at our ingestion rate (< 10k docs/hour) and is trivially debuggable with `curl`. Switch to gRPC only if latency profiling shows HTTP overhead is a bottleneck at production scale.

---

## Phase 2 — Ingestion Consumer

### What was built

- **`IngestionConsumer`** (`@Profile("consumer")`): Spring Kafka `@KafkaListener` on `doc-events`, consumer group `rag-ingest`. Partition key = `doc_id` guarantees per-document ordering (see Design Decisions).
- **`DeduplicationService`**: Computes `SHA-256(content)` and stores in Redis under `dedup:{doc_id}`. Returns `true` (process) or `false` (skip) on `checkAndTrack()`. DELETE removes the Redis key.
- **`IngestionService`**: Routes by `DocOp`. CREATE/UPDATE → dedup check → logs `[WOULD-EMBED]` or `[SKIP-DUP]`. DELETE → logs `[WOULD-DELETE-CHUNKS]`. Phase 3 replaces the `[WOULD-*]` stubs with real chunking/embedding/Qdrant calls.
- **`KafkaConsumerConfig`**: `AckMode.MANUAL_IMMEDIATE` (see Design Decisions), `ErrorHandlingDeserializer` wrapping `JsonDeserializer`, `DefaultErrorHandler` with `FixedBackOff(1s, 3 retries)`.
- **`DlqPublisher`**: Routes failed events to `doc-events-dlq` after retries, with structured error headers for replay.
- **Prometheus + Grafana**: Added to `docker-compose.yml` base infra (always on). Metrics exposed at `:8081/actuator/prometheus`. Grafana auto-provisions Prometheus as datasource.

### Running Phase 2

#### 1. Start all infra (including Prometheus + Grafana)

```bash
docker compose up -d
```

New services: **Prometheus** (port 9090), **Grafana** (port 3000, admin/admin).

#### 2. Build and start the ingestion consumer

```bash
mvn package -DskipTests

# Start consumer (requires Redis and Kafka to be up)
SPRING_PROFILES_ACTIVE=consumer \
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 \
REDIS_HOST=localhost \
java -jar target/streaming-rag-*.jar
```

Or via Maven:
```bash
mvn spring-boot:run -Dspring-boot.run.profiles=consumer
```

Consumer actuator: `http://localhost:8081/actuator/health`

#### 3. Publish events and prove deduplication

**Prove dedup (same content → skipped):**
```bash
# Publish doc first time
java -jar target/streaming-rag-*.jar --spring.profiles.active=producer

# Look for [WOULD-EMBED] in consumer logs:
# [WOULD-EMBED] doc_id=doc-kafka-kraft-001 op=CREATE ~2 chunks

# Publish again (same content, same producer events)
java -jar target/streaming-rag-*.jar --spring.profiles.active=producer

# Second run shows [SKIP-DUP]:
# [SKIP-DUP] doc_id=doc-kafka-kraft-001 op=CREATE — content hash unchanged, skipping
```

**Prove UPDATE triggers re-processing:**
The producer already publishes an UPDATE for `doc-kafka-kraft-001` with changed content — you'll see `[WOULD-EMBED]` for the UPDATE even after the first CREATE was already processed.

**Check consumer group lag:**
```bash
docker compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group rag-ingest \
  --describe
```

#### 4. View metrics in Grafana

1. Open `http://localhost:3000` (admin / admin)
2. **Explore** → select Prometheus datasource
3. Try queries:
   - `rag_events_processed_total` — event count by op + result
   - `rag_ingestion_latency_seconds_bucket` — ingestion freshness histogram

### Design decision: AckMode.MANUAL_IMMEDIATE

Spring Kafka 3.x requires `AckMode.MANUAL` or `MANUAL_IMMEDIATE` for the container to inject `Acknowledgment` into the listener method. `AckMode.RECORD` auto-commits but will not populate `Acknowledgment` — using it with an `Acknowledgment` parameter causes `IllegalStateException` at runtime.

`MANUAL_IMMEDIATE` was chosen over `MANUAL` because offsets commit the instant `ack.acknowledge()` is called (in `IngestionService.process()` on the success path), rather than being batched to the next poll cycle. This gives tighter durability guarantees: a JVM crash after processing but before the next poll will still lose at most one record (which will be re-delivered due to uncommitted offset), not an entire poll batch.

---

## Phase 1 — Setup & Verification

### Prerequisites

- Docker Desktop (or Docker Engine + Compose plugin)
- Java 17+ and Maven 3.9+ (for running the producer locally)

### 1. Copy environment config

```bash
cp .env.example .env
# Edit .env if needed — no keys required for Phase 1
```

### 2. Start infrastructure

```bash
docker compose up -d
```

This starts: **Kafka** (KRaft, port 29092), **Redis** (port 6379), **Qdrant** (port 6333), and **kafka-init** (creates topics then exits).

Wait ~30 seconds for Kafka to initialize, then verify:

```bash
# All infra containers should be healthy
docker compose ps

# Topics should exist
docker compose exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
# Expected output:
#   doc-events
#   doc-events-dlq
```

### 3. Build the Java app

```bash
mvn package -DskipTests
```

### 4. Publish test events (producer)

Run the producer with the `producer` Spring profile. It publishes 5 sample events (3 CREATEs, 1 UPDATE, 1 DELETE) and exits:

```bash
java -jar target/streaming-rag-*.jar --spring.profiles.active=producer
```

Or via Maven:

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=producer
```

Expected output:
```
SENT    doc_id=doc-kafka-kraft-001  op=CREATE → partition=3 offset=0
SENT    doc_id=doc-rag-overview-002 op=CREATE → partition=1 offset=0
SENT    doc_id=doc-qdrant-guide-003 op=CREATE → partition=4 offset=0
SENT    doc_id=doc-kafka-kraft-001  op=UPDATE → partition=3 offset=1   ← same partition as CREATE
SENT    doc_id=doc-deprecated-004   op=DELETE → partition=2 offset=0
=== All events flushed. Producer done. ===
```

Note: `doc-kafka-kraft-001` CREATE and UPDATE land on the **same partition** (guaranteed ordering for that document).

### 5. Verify messages landed in Kafka

```bash
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic doc-events \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" | "
```

Each line: `doc_id | {"doc_id":"...","source":"...","content":"...","timestamp":"...","op":"..."}`

### 6. Verify Qdrant is up

```bash
curl http://localhost:6333/health
# {"title":"qdrant - vector search engine","version":"1.9.0"}

curl http://localhost:6333/collections
# {"result":{"collections":[]},"status":"ok","time":...}
# Empty collection list is correct — Phase 3 will populate it
```

### 7. Tear down

```bash
docker compose down        # stop containers, keep volumes
docker compose down -v     # stop containers, delete volumes (fresh start)
```

---

## Environment Variables

| Variable | Default | Required | Notes |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | No | Use `kafka:9092` inside Docker |
| `REDIS_HOST` | `localhost` | No | |
| `REDIS_PORT` | `6379` | No | |
| `QDRANT_HOST` | `localhost` | No | |
| `QDRANT_PORT` | `6333` | No | |
| `EMBEDDING_SERVICE_URL` | `http://localhost:8001` | No (Phase 3) | |
| `EMBEDDING_MODEL` | `bge-small` | No (Phase 3) | `bge-small` \| `openai` \| `anthropic` |
| `ANTHROPIC_API_KEY` | — | Yes (Phase 4) | Claude answer generation |
| `OPENAI_API_KEY` | — | Phase 3 optional | OpenAI embeddings |
| `SERVER_PORT` | `8080` | No | Query API HTTP port |

---

## Design Decisions

### Partition key = doc_id

All Kafka messages use `doc_id` as the partition key. This routes all operations for a given document to the same partition, guaranteeing they are consumed in production order: `CREATE → UPDATE → DELETE`. Without this, a `DELETE` event could land on a different partition and be processed before its `CREATE` in a multi-consumer setup — an invalid state.

Trade-off: if a small number of documents are updated extremely frequently ("hot docs"), one partition receives disproportionate traffic. Mitigation: add a tenant prefix to the key, or shard by `doc_id_hash % 6` (Kafka already does this with murmur2, so the default behaviour is correct).

### Idempotency via SHA-256 content hash (Phase 2)

The consumer computes `SHA-256(content)` for each incoming event and checks it against a Redis hash (`doc_id → hash`). If the hash matches the stored value, the event is skipped — this handles at-least-once re-delivery from Kafka without re-embedding unchanged documents (embedding API calls are expensive).

Trade-off: SHA-256 collision probability is negligible (2⁻⁶⁴ for documents). The Redis entry has no TTL — for a DELETE event, the entry is removed from Redis alongside the vector deletion.

### UPDATE = delete-all-chunks + re-embed (Phase 3)

When a document is updated, we delete all existing chunks for that `doc_id` and re-chunk/re-embed the new content from scratch. We do not diff at the chunk level.

Rationale: chunk boundaries shift when content changes (a paragraph insertion in the middle shifts all subsequent chunks). A chunk-level diff would require re-numbering, complex ID management, and might miss semantic shifts that span chunk boundaries. The tombstone-and-reinsert approach is simple, correct, and idempotent.

Trade-off: slightly higher embedding API cost for large documents with small changes. Acceptable for a portfolio system; production optimization would require tracking chunk-level hashes.

### Qdrant over pgvector

Qdrant is purpose-built for HNSW-based ANN search and supports filtered vector queries (metadata predicates + ANN in one index scan) without post-filtering approximation loss. pgvector is a valid alternative if Postgres is already in the stack (one less container), but its HNSW implementation is slower for high-dimensional vectors.

---

## Running Application Services (Phase 2+)

Once the Java app and embedding service are fully implemented, start everything with:

```bash
docker compose --profile app build   # build images
docker compose --profile app up -d   # start infra + app services
```
