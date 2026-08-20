package org.sandeep.streamingrag.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Canonical event schema for the "doc-events" Kafka topic.
 *
 * Wire format (JSON):
 * {
 *   "doc_id":    "doc-kafka-kraft-001",
 *   "source":    "tech-blog.example.com",
 *   "content":   "Apache Kafka 3.3 introduced KRaft...",
 *   "timestamp": "2024-01-15T10:30:00Z",
 *   "op":        "CREATE"
 * }
 *
 * Partition key = doc_id (set by producer at send time, not in the payload).
 * This ensures CREATE → UPDATE → DELETE operations for the same document
 * always land on the same partition and are consumed in production order.
 * Without this, a DELETE could be processed before its CREATE across partitions.
 */
public record DocEvent(
        @JsonProperty("doc_id")  String docId,
                                 String source,
                                 String content,
                                 String timestamp,  // ISO-8601, e.g. "2024-01-15T10:30:00Z"
                                 DocOp  op
) {}
