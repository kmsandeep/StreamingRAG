package org.sandeep.streamingrag.config;

/**
 * Metric name constants and tag values for all Micrometer instruments in this service.
 *
 * Centralising names here serves two purposes:
 *   1. Compile-time safety — a typo in a metric name would create a ghost metric that
 *      never appears in Prometheus, which is silent and hard to debug.
 *   2. Single source of truth for dashboard builders — anyone writing a Grafana query
 *      can grep this class rather than reading through service code.
 *
 * Instruments are created lazily inside the service using Counter.builder() / Timer.builder()
 * rather than as Spring beans, because Micrometer tags are part of the meter identity —
 * a counter with tag op=CREATE and one with op=DELETE are different meters, so you can't
 * pre-create a single "events processed" Counter bean and just increment it.
 */
public final class MetricsConfig {

    // ------------------------------------------------------------------
    // Metric names (used as Prometheus metric name prefix, dots → underscores)
    // ------------------------------------------------------------------

    /** Counter — incremented for every event that completes the ingestion pipeline. */
    public static final String EVENTS_PROCESSED = "rag.events.processed";

    /**
     * Timer — measures wall-clock time from the event's publish timestamp to the
     * moment the consumer processes it. This is the "index freshness" signal:
     * how stale is the knowledge base relative to the event stream?
     *
     * In Prometheus: rag_ingestion_latency_seconds_sum / rag_ingestion_latency_seconds_count
     */
    public static final String INGESTION_LATENCY = "rag.ingestion.latency";

    // ------------------------------------------------------------------
    // Tag keys
    // ------------------------------------------------------------------

    /** Tag key for the Kafka event operation: CREATE, UPDATE, DELETE. */
    public static final String TAG_OP = "op";

    /**
     * Tag key for the processing outcome.
     * Allows dashboards to distinguish processed vs skipped (dup) vs dead-lettered
     * in a single metric query using label filters.
     */
    public static final String TAG_RESULT = "result";

    // ------------------------------------------------------------------
    // Tag values for TAG_RESULT
    // ------------------------------------------------------------------

    /** Event was new or changed — chunking + embedding would be invoked (Phases 3+). */
    public static final String RESULT_PROCESSED = "processed";

    /** Event was a duplicate (same content hash) — skipped without embedding. */
    public static final String RESULT_SKIPPED = "skipped";

    /**
     * Event failed processing after all retries and was routed to the DLQ.
     * Dashboard alert: any non-zero rate here needs investigation.
     */
    public static final String RESULT_DEAD_LETTERED = "dead_lettered";


    /**
     * Timer — end-to-end query latency: embed question + Qdrant search + LLM call.
     * In Prometheus: rag_query_latency_seconds_bucket (histogram)
     * Use histogram_quantile(0.95, ...) for p95 query latency in Grafana.
     */
    public static final String QUERY_LATENCY = "rag.query.latency";
    private MetricsConfig() {
        throw new UnsupportedOperationException("Constants class");
    }
}

