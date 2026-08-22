package org.sandeep.streamingrag.service;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.api.QueryResponse;
import org.sandeep.streamingrag.api.QuerySource;
import org.sandeep.streamingrag.client.EmbeddingClient;
import org.sandeep.streamingrag.client.OllamaClient;
import org.sandeep.streamingrag.client.dto.EmbedResponse;
import org.sandeep.streamingrag.config.MetricsConfig;
import org.sandeep.streamingrag.model.Chunk;
import org.sandeep.streamingrag.model.DocOp;
import org.sandeep.streamingrag.model.ScoredPoint;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/**
 * Orchestrates the full query pipeline:
 *   1. Embed the question using the same model as the ingestion pipeline.
 *      (Critical: question and document vectors must be in the same embedding space.)
 *   2. Search Qdrant for the top-k most similar chunks.
 *   3. If no relevant chunks found, return a hedged response — do NOT call the LLM.
 *      (Calling the LLM with empty context causes hallucination with no grounding.)
 *   4. Build a grounded prompt with numbered context blocks.
 *   5. Call Ollama to generate the answer.
 *   6. Return the answer with source citations and latency.
 *
 * Profile: query-api — only active when this JAR runs with --spring.profiles.active=query-api.
 * This prevents QueryService (and its Ollama/Qdrant dependencies) from starting when
 * running as the ingestion consumer.
 */
@Slf4j
@Service
@Profile("query-api")
@RequiredArgsConstructor
public class QueryService {

    private static final String HEDGED_ANSWER =
            "I don't have enough information to answer this based on the available documents.";

    private final EmbeddingClient embeddingClient;
    private final QdrantService   qdrantService;
    private final OllamaClient    ollamaClient;
    private final PromptBuilder   promptBuilder;
    private final MeterRegistry   meterRegistry;

    @Value("${query.top-k:5}")
    private int topK;

    @Value("${query.min-score:0.0}")
    private float minScore;

    /**
     * Execute the full RAG query pipeline.
     *
     * @param question the user's question (already validated by QueryController)
     * @return structured response with answer, sources, and latency
     */
    public QueryResponse query(String question) {
        long startMs = Instant.now().toEpochMilli();

        return Timer.builder(MetricsConfig.QUERY_LATENCY)
                .description("End-to-end query latency: embed + search + LLM")
                .register(meterRegistry)
                .record(() -> executeQuery(question, startMs));
    }

    // -------------------------------------------------------------------------

    private QueryResponse executeQuery(String question, long startMs) {
        // Step 1: embed the question
        // Reuse EmbeddingClient — same model, same vector space as ingestion.
        // The chunk_id "query" is a sentinel; it is never stored in Qdrant.
        Chunk queryChunk = new Chunk("query", "query", question, 0);
        EmbedResponse embedResp = embeddingClient.embed(List.of(queryChunk));

        if (embedResp.embeddings().isEmpty()) {
            log.warn("[QUERY] Embedding service returned empty response for question");
            return hedged(startMs);
        }
        List<Float> queryVector = embedResp.embeddings().get(0).vector();

        // Step 2: Qdrant vector search
        List<ScoredPoint> hits = qdrantService.searchByVector(queryVector, topK);

        // Step 3: filter by minimum score, hedge if nothing relevant
        List<ScoredPoint> relevant = hits.stream()
                .filter(p -> p.score() >= minScore)
                .toList();

        if (relevant.isEmpty()) {
            log.info("[QUERY] No chunks above minScore={} — returning hedged response", minScore);
            return hedged(startMs);
        }

        log.info("[QUERY] {} relevant chunk(s) found, top score={}",
                relevant.size(), relevant.get(0).score());

        // Step 4: build grounded prompt
        PromptBuilder.PromptParts parts = promptBuilder.build(question, relevant);

        // Step 5: call LLM
        String answer = ollamaClient.chat(parts.systemPrompt(), parts.userMessage());

        // Step 6: assemble response
        List<QuerySource> sources = relevant.stream()
                .map(p -> new QuerySource(p.docId(), p.chunkId(), p.source(), p.score()))
                .toList();

        long latencyMs = Instant.now().toEpochMilli() - startMs;
        log.info("[QUERY] Answered in {}ms from {} source(s)", latencyMs, sources.size());
        return new QueryResponse(answer, sources, latencyMs);
    }

    private QueryResponse hedged(long startMs) {
        long latencyMs = Instant.now().toEpochMilli() - startMs;
        return new QueryResponse(HEDGED_ANSWER, List.of(), latencyMs);
    }
}
