package org.sandeep.streamingrag.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

/**
 * Qdrant connection configuration.
 *
 * Values are injected from application.yml / environment variables so no
 * code change is needed to switch between local dev (localhost:6333) and
 * Docker Compose (qdrant:6333).
 */
@Configuration
public class QdrantConfig {

    @Value("${qdrant.host:localhost}")
    private String host;

    @Value("${qdrant.port:6333}")
    private int port;

    @Value("${qdrant.collection:doc-chunks}")
    private String collection;

    public String getBaseUrl() {
        return "http://%s:%s".formatted(host,port);
    }

    public String getCollection() {
        return collection;
    }
}
