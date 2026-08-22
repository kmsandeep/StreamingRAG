package org.sandeep.streamingrag.api;

import java.util.List;

/**
 * Response body for POST /query.
 *
 * answer          — LLM-generated text, grounded in the retrieved context.
 * sources         — the Qdrant chunks used to build the prompt; empty when the
 *                   answer is a hedged refusal (no relevant documents found).
 * queryLatencyMs  — end-to-end latency from request receipt to response sent,
 *                   useful for the Phase 6 freshness and performance demo.
 */
public record QueryResponse(
        String            answer,
        List<QuerySource> sources,
        long              queryLatencyMs
) {}
