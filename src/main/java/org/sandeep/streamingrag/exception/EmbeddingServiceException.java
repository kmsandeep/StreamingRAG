package org.sandeep.streamingrag.exception;

/**
 * Thrown when the embedding service returns a non-2xx response or is unreachable.
 *
 * Extends RuntimeException so it propagates unchecked through IngestionService.process()
 * to Spring Kafka's DefaultErrorHandler, which will:
 *   1. Retry up to 3 times with 1s FixedBackOff (transient HTTP errors, service restart)
 *   2. After exhausting retries, route the original Kafka record to doc-events-dlq
 *
 * Wraps the original cause so the DLQ headers include the full stack trace.
 */
public class EmbeddingServiceException extends RuntimeException {

    public EmbeddingServiceException(String message) {
        super(message);
    }

    public EmbeddingServiceException(String message, Throwable cause) {
        super(message, cause);
    }
}
