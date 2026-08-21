package org.sandeep.streamingrag.client.dto;

import java.util.List;

/** Batch embed request — all chunks for one document sent in a single HTTP call. */
public record EmbedRequest(List<ChunkInput> chunks) {}
