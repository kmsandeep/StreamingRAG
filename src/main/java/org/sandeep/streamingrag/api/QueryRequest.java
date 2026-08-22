package org.sandeep.streamingrag.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * Request body for POST /query.
 *
 * Max 1000 chars (≈ 250 tokens) — keeps the question within a reasonable
 * token budget when appended to the context in the LLM prompt.
 */
public record QueryRequest(
        @NotBlank(message = "question must not be blank")
        @Size(max = 1000, message = "question must not exceed 1000 characters")
        String question
) {}
