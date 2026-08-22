# Streaming RAG

A **Streaming RAG (Retrieval-Augmented Generation)** system where the knowledge base updates continuously from a Kafka event stream. Queries retrieve against near-real-time data — no batch reloads, no restart required.

**Portfolio focus:** continuous ingestion with at-least-once delivery + idempotency, consumer outage recovery without data loss, and a deterministic vector update pipeline (chunk → embed → upsert).

---

## Architecture

```
Data Sources
     │
     ▼  JSON events (doc_id as partition key)
Kafka topic: "doc-events"
     │  6 partitions, KRaft mode (no ZooKeeper)
     │  DLQ: "doc-events-dlq" after 3 retries
     ▼
┌─────────────────────────────────────┐
│  Ingestion Consumer  (Java/Spring)  │  profile: consumer, port 8081
│  ─────────────────────────────────  │
│  1. SHA-256 dedup  →  Redis         │  skip if content unchanged
│  2. TextChunker    →  ~500 tok/chunk│  word-boundary, 50-tok overlap
│  3. EmbeddingClient → Python svc    │  batch HTTP POST /embed
│  4. QdrantService  → Qdrant upsert  │  idempotent by chunk_id UUID
└─────────────────────────────────────┘
          │                    │
     Redis 7              Qdrant v1.9
  (dedup hashes)         (HNSW vectors)

          ▼  [Phase 4 — next]
┌─────────────────────────────────────┐
│  Query API  (Java/Spring)           │  profile: query-api, port 8080
│  POST /query {"question":"..."}     │
│  ─────────────────────────────────  │
│  1. Embed question  → Python svc    │
│  2. Qdrant top-k search             │
│  3. Build prompt + retrieved chunks │
│  4. Claude API  →  structured JSON  │
│     {answer, sources[], scores[]}   │
└─────────────────────────────────────┘

Observability: Prometheus (9090) + Grafana (3000)
               scrapes /actuator/prometheus + /metrics
```

---

## Tech Stack

| Layer | Choice | Rationale |
|---|---|---|
| Event backbone | Kafka 3.7, KRaft mode | No ZooKeeper; combined broker+controller for dev simplicity |
| Ingestion consumer | Java 17, Spring Boot 3.2, Spring Kafka | Mature Kafka client; `AckMode.MANUAL_IMMEDIATE` for offset-level durability |
| Chunking | Java (custom word-boundary splitter) | Configurable size/overlap; deterministic `{doc_id}_{index}` IDs, no tokenizer dependency |
| Embedding service | Python 3.11, FastAPI, sentence-transformers | `bge-small-en-v1.5` runs locally — no API key needed; L2-normalized for cosine == dot-product |
| Vector DB | Qdrant v1.19 | Purpose-built HNSW, filtered payload search, native upsert by ID (idempotent) |
| Dedup / version tracking | Redis 7 | Sub-ms O(1) hash lookup; ~32 bytes per doc entry |
| Query API | Java Spring Boot (same JAR, `query-api` profile) | Shared codebase; separate profile prevents running both on same port |
| LLM | Anthropic Claude (claude-3-haiku) | Structured JSON output with citations; Phase 4 |
| Observability | Micrometer + Prometheus + Grafana | Pull-model scrape; always-on in Docker Compose base infra |
| Orchestration | Docker Compose, single file | All services networked; `--profile app` gates application containers |

---

## Phase Status

| Phase | Description | Status |
|---|---|---|
| **1** | Infrastructure skeleton (Kafka KRaft, Redis, Qdrant, Prometheus, Grafana) + sample producer | ✅ Done |
| **2** | Ingestion consumer — SHA-256 dedup, DLQ, Micrometer metrics | ✅ Done |
| **3** | Chunking + embedding pipeline → Qdrant (bge-small, local) | ✅ Done |
| **3.1** | Integration hardening: Qdrant v1.19 batch API, camelCase DTO fix, Content-Type headers | ✅ Done |
| **4** | Query API + Claude LLM integration | 🔜 Next |
| **5** | Resilience & freshness demo script | 🔜 |
| **6** | Observability dashboards, eval set, final polish | 🔜 |

---

## Quick Start (Phases 1–3 + integration fixes fully operational)

### Prerequisites

- Docker Desktop (or Docker Engine + Compose plugin)
- Java 17+ and Maven 3.9+

### 1. Configure environment

```bash
cp .env.example .env
# No API keys needed for Phases 1–3.
# ANTHROPIC_API_KEY only required for Phase 4 (query API).
```

### 2. Build the Java app

```bash
mvn package -DskipTests
```

### 3. Start all services

```bash
# Build app images and start everything
docker compose --profile app build
docker compose --profile app up -d
```

This starts: **Kafka** (KRaft, port 29092), **Redis** (6379), **Qdrant** (6333), **Prometheus** (9090), **Grafana** (3000), **embedding-service** (8001), and **ingestion-consumer** (8081).

> **First run note:** the embedding service downloads `bge-small-en-v1.5` (~134 MB) baked into the Docker image layer. Subsequent starts use the `bge-model-cache` volume and load in ~5 s.

Wait for the embedding service to be ready:

```bash
docker compose logs -f embedding-service
# Ready when: INFO: Application startup complete.

# Or check health endpoint:
curl -s http://localhost:8001/health
# {"status":"ok","model":"BAAI/bge-small-en-v1.5","dim":384}
```

### 4. Publish sample documents

```bash
java -jar target/streaming-rag-*.jar --spring.profiles.active=producer
```

Publishes 5 events — 3 CREATEs, 1 UPDATE, 1 DELETE — and exits:

```
SENT  doc_id=doc-kafka-kraft-001   op=CREATE  partition=3 offset=0
SENT  doc_id=doc-rag-overview-002  op=CREATE  partition=1 offset=0
SENT  doc_id=doc-qdrant-guide-003  op=CREATE  partition=4 offset=0
SENT  doc_id=doc-kafka-kraft-001   op=UPDATE  partition=3 offset=1  ← same partition as CREATE
SENT  doc_id=doc-deprecated-004    op=DELETE  partition=2 offset=0
=== All events flushed. Producer done. ===
```

`doc-kafka-kraft-001` CREATE and UPDATE land on the **same partition** — ordering per document is guaranteed.

### 5. Verify vectors are in Qdrant

```bash
# Point count
curl -s http://localhost:6333/collections/doc-chunks/points/count | python3 -m json.tool

# List points with doc_id payload (requires jq)
curl -s "http://localhost:6333/collections/doc-chunks/points/scroll?limit=20" \
  | jq '[.result.points[] | {id: .id, doc_id: .payload.doc_id, chunk_index: .payload.chunk_index}]'
```

Expected: ~4–8 points across 3 documents (`doc-deprecated-004` was deleted; `doc-kafka-kraft-001` was updated — old chunks replaced).

---

## Deduplication Proof

```bash
# Run producer twice — second run should skip all docs (same content)
java -jar target/streaming-rag-*.jar --spring.profiles.active=producer
java -jar target/streaming-rag-*.jar --spring.profiles.active=producer

# Consumer logs on second run:
# [SKIP-DUP] doc_id=doc-kafka-kraft-001 op=CREATE — content hash unchanged, skipping
# [SKIP-DUP] doc_id=doc-rag-overview-002 op=CREATE — content hash unchanged, skipping
# ...

# Redis dedup keys:
docker compose exec redis redis-cli KEYS "dedup:*"
docker compose exec redis redis-cli GET "dedup:doc-kafka-kraft-001"
```

---

## Consumer Group Lag

```bash
docker compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group rag-ingest \
  --describe
```

---

## Observability

### Metrics endpoint

```bash
# Ingestion consumer metrics (Prometheus format)
curl -s http://localhost:8081/actuator/prometheus | grep rag_

# Embedding service metrics
curl -s http://localhost:8001/metrics | grep embed
```

Key metrics:

| Metric | Description |
|---|---|
| `rag_events_processed_total{op, result}` | Events by op (CREATE/UPDATE/DELETE) and result (processed/skipped/dead_lettered) |
| `rag_ingestion_latency_seconds` | Histogram: event publish timestamp → consumer processing (index freshness) |
| `http_server_requests_seconds` (embedding-service) | Embedding endpoint latency |

### Grafana

1. Open `http://localhost:3000` — credentials: `admin` / `admin`
2. **Explore** → select **Prometheus** datasource
3. Sample PromQL queries:
   ```promql
   # Events processed per minute by operation
   rate(rag_events_processed_total[1m])

   # 95th-percentile ingestion latency
   histogram_quantile(0.95, rate(rag_ingestion_latency_seconds_bucket[5m]))

   # Skip ratio (dedup effectiveness)
   rate(rag_events_processed_total{result="skipped"}[5m])
     / rate(rag_events_processed_total[5m])
   ```

### Prometheus

Direct query UI: `http://localhost:9090`

---

## Project Structure

```
streaming-rag/
├── src/main/java/org/sandeep/streamingrag/
│   ├── client/
│   │   ├── EmbeddingClient.java          # HTTP client → Python /embed endpoint
│   │   └── dto/                          # ChunkInput, ChunkEmbedding, EmbedRequest/Response
│   ├── config/
│   │   ├── KafkaConsumerConfig.java      # AckMode.MANUAL_IMMEDIATE, error handler, DLQ
│   │   ├── KafkaConfig.java              # Topic beans (doc-events, doc-events-dlq)
│   │   ├── MetricsConfig.java            # Metric name constants
│   │   ├── QdrantConfig.java             # Host/port/collection from @Value
│   │   └── RestTemplateConfig.java       # 5s connect / 60s read timeouts
│   ├── consumer/
│   │   └── IngestionConsumer.java        # @KafkaListener, delegates to IngestionService
│   ├── exception/
│   │   └── EmbeddingServiceException.java
│   ├── model/
│   │   ├── Chunk.java                    # record: chunkId, docId, text, chunkIndex
│   │   ├── DocEvent.java                 # Kafka message schema
│   │   └── DocOp.java                    # CREATE | UPDATE | DELETE
│   ├── producer/
│   │   └── SampleEventProducer.java      # CLI producer (profile: producer)
│   └── service/
│       ├── DeduplicationService.java     # SHA-256 → Redis
│       ├── DlqPublisher.java             # Routes failed events to DLQ topic
│       ├── IngestionService.java         # Pipeline orchestration (dedup→chunk→embed→upsert)
│       ├── QdrantService.java            # Qdrant REST client (upsert, delete, collection init)
│       └── TextChunker.java              # Word-boundary sliding window splitter
├── embedding-service/
│   ├── main.py                           # FastAPI: /embed, /health, /metrics
│   ├── requirements.txt
│   └── Dockerfile
├── docker-compose.yml
├── Dockerfile                            # Multi-stage: Maven build → JRE runtime
├── prometheus/prometheus.yml             # Scrape config: consumer + embedding-service
├── grafana/provisioning/                 # Auto-provisioned Prometheus datasource
└── .env.example
```

---

## Environment Variables

| Variable | Default | Required For | Notes |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | Always | Use `kafka:9092` inside Docker |
| `REDIS_HOST` | `localhost` | Always | |
| `REDIS_PORT` | `6379` | Always | |
| `QDRANT_HOST` | `localhost` | Phase 3+ | |
| `QDRANT_PORT` | `6333` | Phase 3+ | |
| `QDRANT_COLLECTION` | `doc-chunks` | Phase 3+ | |
| `EMBEDDING_SERVICE_URL` | `http://localhost:8001` | Phase 3+ | |
| `EMBEDDING_MODEL_NAME` | `BAAI/bge-small-en-v1.5` | Phase 3+ | Set in embedding-service container |
| `CHUNKER_CHUNK_SIZE_CHARS` | `2000` | Phase 3+ | ~500 tokens (4 chars ≈ 1 token) |
| `CHUNKER_OVERLAP_CHARS` | `200` | Phase 3+ | ~50-token overlap between chunks |
| `ANTHROPIC_API_KEY` | — | Phase 4 | Claude answer generation |
| `GRAFANA_ADMIN_PASSWORD` | `admin` | Optional | Change for non-local deployments |
| `SERVER_PORT` | `8080` | Phase 4 | Query API HTTP port |
| `CONSUMER_SERVER_PORT` | `8081` | Phase 2+ | Actuator/metrics port for consumer |

Copy `.env.example` → `.env`. The `.env` file is gitignored — never commit API keys.

---

## Design Decisions

### Partition key = `doc_id`

All Kafka messages use `doc_id` as the partition key. This routes every operation for a given document to the same partition, guaranteeing consumption order: `CREATE → UPDATE → DELETE`. Without it, a `DELETE` on partition 2 could be processed before a `CREATE` on partition 3 — leaving stale vectors in Qdrant.

**Trade-off:** high-frequency documents ("hot docs") create partition skew. At portfolio scale this is irrelevant; in production, add a tenant prefix or hash-distribute with a secondary key.

### Idempotency via SHA-256 content hash

`DeduplicationService` computes `SHA-256(content)` and stores it in Redis under `dedup:{doc_id}`. If the hash matches on a subsequent delivery (Kafka at-least-once re-delivery), the event is skipped before any expensive I/O.

**Trade-off:** collision probability is negligible (2⁻⁶⁴). Redis entries have no TTL — a `DELETE` event removes the Redis key alongside the Qdrant vectors, keeping both stores consistent.

### `AckMode.MANUAL_IMMEDIATE` (not `RECORD`)

Spring Kafka 3.x only injects `Acknowledgment` into listener method parameters when `AckMode` is `MANUAL` or `MANUAL_IMMEDIATE`. `RECORD` auto-commits and leaves the parameter null — calling `.acknowledge()` on it throws `IllegalStateException`.

`MANUAL_IMMEDIATE` commits the offset the instant `ack.acknowledge()` is called on the success path (inside `IngestionService.process()`). `MANUAL` would batch commits to the next poll cycle — a JVM crash in that window could re-deliver an entire batch instead of just one record.

### UPDATE = delete-all + re-embed (not diff)

On `UPDATE`, all existing Qdrant chunks for the document are deleted before re-chunking and re-embedding. A chunk-level diff is not used.

**Why:** chunk boundaries shift whenever text is inserted or removed (a paragraph inserted in the middle shifts every downstream chunk index). Diffing would require re-numbering, complex partial overlap handling, and would miss semantic shifts that span boundaries. Tombstone-and-reinsert is simpler, correct, and idempotent — processing the same `UPDATE` twice produces the same Qdrant state.

**Trade-off:** re-embeds the entire document for any change, including single-word edits. Acceptable at portfolio scale. Production optimization: track per-chunk hashes and only re-embed changed chunks.

### Deterministic UUID for Qdrant point IDs

Qdrant requires UUID point IDs. We derive them via `UUID.nameUUIDFromBytes(chunkId.getBytes(UTF_8))` where `chunkId = "{doc_id}_{chunkIndex}"`. The same chunk always maps to the same UUID, making upserts fully idempotent: re-processing an event overwrites the existing point rather than creating a duplicate.

### REST over gRPC for Qdrant

The Qdrant gRPC Java client adds ~30 JARs and requires Protobuf setup. REST achieves the same throughput at our ingestion rate and is `curl`-debuggable with no additional tooling. Switch to gRPC only if latency profiling identifies HTTP overhead as a bottleneck.

### bge-small: L2 normalization enables cosine == dot-product

`BAAI/bge-small-en-v1.5` is trained with cosine similarity loss. After L2 normalization (applied in `main.py` via `normalize_embeddings=True`), cosine similarity equals dot-product. Qdrant's HNSW index uses SIMD-accelerated dot-product arithmetic — normalization lets us get maximum throughput with no semantic cost.

### Qdrant over pgvector

Qdrant's HNSW index is purpose-built for high-dimensional ANN search and supports filtered queries (metadata predicates + ANN in a single index scan, no post-filtering approximation loss). pgvector is a valid alternative if Postgres is already in the stack (one less container), but its HNSW implementation is slower for 384+ dim vectors and filtered search requires a two-pass approach.

---

## Tear Down

```bash
docker compose --profile app down        # stop containers, keep volumes
docker compose --profile app down -v     # stop containers + delete all volumes (fresh start)
```
