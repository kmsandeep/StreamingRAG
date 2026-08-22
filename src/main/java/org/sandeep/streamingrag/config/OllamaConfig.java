package org.sandeep.streamingrag.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

/**
 * Ollama LLM connection configuration.
 *
 * Why Ollama over Anthropic/OpenAI?
 *   Runs entirely in Docker — no API key, no cost, no network dependency.
 *   Exposes an OpenAI-compatible /v1/chat/completions endpoint, so the
 *   OllamaClient can be swapped for any OpenAI-compatible provider by
 *   changing OLLAMA_BASE_URL and OLLAMA_MODEL — no code change required.
 *
 * Default model: llama3.2:3b
 *   ~2 GB download, runs on CPU, strong instruction following.
 *   Override via OLLAMA_MODEL env var: mistral:7b, phi3:mini, gemma2:2b, etc.
 */
@Configuration
public class OllamaConfig {

    @Value("${ollama.base-url:http://localhost:11434}")
    private String baseUrl;

    /** Ollama model tag — must match a pulled model in the ollama container. */
    @Value("${ollama.model:llama3.2:3b}")
    private String model;

    /** Maximum tokens to generate in the answer. */
    @Value("${ollama.max-tokens:1024}")
    private int maxTokens;

    public String getBaseUrl() { return baseUrl; }
    public String getModel()   { return model; }
    public int getMaxTokens()  { return maxTokens; }
}
