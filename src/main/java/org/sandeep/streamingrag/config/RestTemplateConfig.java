package org.sandeep.streamingrag.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

/**
 * RestTemplate bean shared by EmbeddingClient and QdrantService.
 *
 * Timeouts:
 *   - connectTimeout (5s): how long to wait for a TCP connection to be established.
 *     A service that is completely unreachable will fail fast and trigger a retry.
 *   - readTimeout (60s): how long to wait for the response body after the connection
 *     is established. Embedding 500-token chunks on a single CPU takes ~100-300ms;
 *     60s is generous enough for cold-start latency but prevents infinite hangs.
 *
 * Why SimpleClientHttpRequestFactory over HttpComponentsClientHttpRequestFactory?
 *   Avoids adding the Apache HttpClient dependency. SimpleClientHttpRequestFactory uses
 *   JDK's built-in HttpURLConnection, which is sufficient for this low-concurrency
 *   ingestion pipeline. Switch to HttpComponents if connection pooling becomes
 *   necessary (e.g., sustained 100+ concurrent embedding requests).
 */
@Configuration
public class RestTemplateConfig {

    @Value("${http.client.connect-timeout-ms:5000}")
    private int connectTimeoutMs;

    @Value("${http.client.read-timeout-ms:60000}")
    private int readTimeoutMs;

    @Bean
    public RestTemplate restTemplate() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(connectTimeoutMs);
        factory.setReadTimeout(readTimeoutMs);
        return new RestTemplate(factory);
    }
}
