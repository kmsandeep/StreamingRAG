package org.sandeep.streamingrag.api;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.service.QueryService;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * REST controller for the query API endpoint.
 *
 * @Profile("query-api"): this controller (and QueryService) only activate when the
 * JAR runs with SPRING_PROFILES_ACTIVE=query-api. Running with the "consumer" profile
 * starts only the ingestion pipeline — no web endpoints are exposed there.
 *
 * Error handling strategy:
 *   - Validation failures (@Valid) → 400 via Spring's DefaultHandlerExceptionResolver
 *   - OllamaException (LLM unreachable) → 502 via @ExceptionHandler
 *   - Any other exception → 500 via @ExceptionHandler
 *   - "No relevant documents" → 200 with hedged answer (not an error — valid outcome)
 */
@Slf4j
@RestController
@RequestMapping("/query")
@Profile("query-api")
@RequiredArgsConstructor
public class QueryController {

    private final QueryService queryService;

    /**
     * Ask a question; receive a grounded answer with document citations.
     *
     * Flow: embed question → Qdrant top-k search → PromptBuilder → Ollama → response.
     * If no relevant documents are found, returns a hedged refusal (HTTP 200).
     */
    @PostMapping
    public ResponseEntity<QueryResponse> query(@Valid @RequestBody QueryRequest request) {
        log.info("[QUERY] question=\"{}\"", request.question());
        QueryResponse response = queryService.query(request.question());
        log.info("[QUERY] answered in {}ms, {} source(s)", response.queryLatencyMs(), response.sources().size());
        return ResponseEntity.ok(response);
    }

    // -------------------------------------------------------------------------

    // -------------------------------------------------------------------------
    // Exception handlers
    // -------------------------------------------------------------------------

    /**
     * @Valid failures (blank question, too long).
     * Must be explicitly registered — the generic Exception handler below would
     * otherwise intercept MethodArgumentNotValidException first, returning 500.
     */
    @ExceptionHandler(org.springframework.web.bind.MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, String>> handleValidationException(
            org.springframework.web.bind.MethodArgumentNotValidException ex) {
        String detail = ex.getBindingResult().getFieldErrors().stream()
                .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
                .reduce((a, b) -> a + "; " + b)
                .orElse(ex.getMessage());
        return ResponseEntity.badRequest()
                .body(Map.of("error", "Validation failed", "detail", detail));
    }

    @ExceptionHandler(org.sandeep.streamingrag.exception.OllamaException.class)
    public ResponseEntity<Map<String, String>> handleOllamaException(
            org.sandeep.streamingrag.exception.OllamaException ex) {
        log.error("[QUERY] LLM error: {}", ex.getMessage());
        return ResponseEntity.status(502)
                .body(Map.of("error", "LLM service unavailable", "detail", ex.getMessage()));
    }

    @ExceptionHandler(org.sandeep.streamingrag.exception.EmbeddingServiceException.class)
    public ResponseEntity<Map<String, String>> handleEmbeddingException(
            org.sandeep.streamingrag.exception.EmbeddingServiceException ex) {
        log.error("[QUERY] Embedding error: {}", ex.getMessage());
        return ResponseEntity.status(502)
                .body(Map.of("error", "Embedding service unavailable", "detail", ex.getMessage()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, String>> handleGenericException(Exception ex) {
        log.error("[QUERY] Unexpected error", ex);
        return ResponseEntity.internalServerError()
                .body(Map.of("error", "Internal server error", "detail", ex.getMessage()));
    }
}
