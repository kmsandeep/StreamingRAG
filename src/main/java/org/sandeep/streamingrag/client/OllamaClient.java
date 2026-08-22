package org.sandeep.streamingrag.client;

import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.config.OllamaConfig;
import org.sandeep.streamingrag.exception.OllamaException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

import java.util.List;
import java.util.Map;

/**
 * HTTP client for Ollama's OpenAI-compatible chat completions API.
 *
 * Why OpenAI-compatible schema?
 *   Ollama exposes POST /v1/chat/completions with the same request/response
 *   structure as OpenAI's API. This means OllamaClient can be swapped for any
 *   OpenAI-compatible provider (Groq, Together AI, OpenAI itself) by changing
 *   OLLAMA_BASE_URL and OLLAMA_MODEL environment variables — no code change.
 *
 * No SDK needed:
 *   RestTemplate is already present in the project. An SDK would add dependency
 *   weight and tie the client to a specific provider's library version.
 *
 * stream: false
 *   We request the complete response in one shot. Streaming would require SSE
 *   handling and complicates the query response contract. Add streaming in Phase 5
 *   if latency becomes a user-experience concern.
 */
@Slf4j
@Component
public class OllamaClient {

    private final RestTemplate restTemplate;
    private final OllamaConfig config;

    public OllamaClient(RestTemplate restTemplate, OllamaConfig config) {
        this.restTemplate = restTemplate;
        this.config = config;
    }

    /**
     * Sends a chat completion request to Ollama and returns the generated text.
     *
     * @param systemPrompt grounding/role instruction
     * @param userMessage  the user's question with numbered context blocks
     * @return the model's text response
     * @throws OllamaException if the HTTP call fails or returns non-2xx
     */
    public String chat(String systemPrompt, String userMessage) {
        String url = config.getBaseUrl() + "/v1/chat/completions";

        // OpenAI chat completions request schema
        Map<String, Object> body = Map.of(
                "model",      config.getModel(),
                "max_tokens", config.getMaxTokens(),
                "stream",     false,
                "messages",   List.of(
                        Map.of("role", "system",  "content", systemPrompt),
                        Map.of("role", "user",    "content", userMessage)
                )
        );

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        log.debug("[OLLAMA] POST {} model={} maxTokens={}",
                url, config.getModel(), config.getMaxTokens());

        try {
            ResponseEntity<Map> response =
                    restTemplate.postForEntity(url, new HttpEntity<>(body, headers), Map.class);

            if (!response.getStatusCode().is2xxSuccessful() || response.getBody() == null) {
                throw new OllamaException("Ollama returned status " + response.getStatusCode());
            }

            return extractContent(response.getBody());

        } catch (RestClientException ex) {
            throw new OllamaException("Ollama request failed: " + ex.getMessage(), ex);
        }
    }

    /**
     * Parses choices[0].message.content from the OpenAI chat completions response.
     *
     * Response shape:
     * {
     *   "choices": [{ "message": { "role": "assistant", "content": "..." } }]
     * }
     */
    @SuppressWarnings("unchecked")
    private String extractContent(Map<?, ?> body) {
        try {
            List<Map<String, Object>> choices = (List<Map<String, Object>>) body.get("choices");
            if (choices == null || choices.isEmpty()) {
                throw new OllamaException("Ollama response has no choices");
            }
            Map<String, Object> message = (Map<String, Object>) choices.get(0).get("message");
            String content = (String) message.get("content");
            if (content == null || content.isBlank()) {
                throw new OllamaException("Ollama response content is empty");
            }
            log.debug("[OLLAMA] Received {} chars", content.length());
            return content.strip();
        } catch (ClassCastException | NullPointerException e) {
            throw new OllamaException("Unexpected Ollama response structure: " + body, e);
        }
    }
}
