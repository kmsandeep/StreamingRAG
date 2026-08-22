package org.sandeep.streamingrag.exception;

/**
 * Thrown when the Ollama API call fails (non-2xx response or network error).
 * Unchecked so it propagates naturally to Spring MVC's exception handler,
 * which maps it to a 502 Bad Gateway response.
 */
public class OllamaException extends RuntimeException {
    public OllamaException(String message) { super(message); }
    public OllamaException(String message, Throwable cause) { super(message, cause); }
}
