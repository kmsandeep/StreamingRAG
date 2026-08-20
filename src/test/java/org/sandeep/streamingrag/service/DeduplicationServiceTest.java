package org.sandeep.streamingrag.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.model.DocOp;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit tests for DeduplicationService.
 *
 * Proves the four dedup scenarios that the Phase 2 acceptance criteria require:
 *   1. New document → processed (Redis key written, returns true)
 *   2. Same document published again → skipped (Redis key unchanged, returns false)
 *   3. Document with changed content → reprocessed (Redis key updated, returns true)
 *   4. DELETE event → always processed, Redis key removed (returns true)
 *
 * Redis is mocked; no external infrastructure needed to run these tests.
 */
@ExtendWith(MockitoExtension.class)
class DeduplicationServiceTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    @InjectMocks
    private DeduplicationService deduplicationService;

    private static final String DOC_ID = "doc-test-001";
    private static final String CONTENT = "Apache Kafka uses KRaft for consensus.";
    private static final String REDIS_KEY = "dedup:" + DOC_ID;


    // ------------------------------------------------------------------

    @Test
    @DisplayName("New document: returns true, Redis key written with SHA-256 hash")
    void newDocument_shouldProcessAndStoreHash() {
        // Redis has no existing entry for this doc_id
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(REDIS_KEY)).thenReturn(null);

        DocEvent event = createEvent(DocOp.CREATE, CONTENT);
        boolean result = deduplicationService.checkAndTrack(event);

        assertThat(result).isTrue();
        verify(valueOps).set(eq(REDIS_KEY), eq(DeduplicationService.sha256(CONTENT)));
    }

    @Test
    @DisplayName("Duplicate document: returns false, Redis key NOT updated")
    void duplicateDocument_shouldSkipAndLeaveHashUnchanged() {
        String existingHash = DeduplicationService.sha256(CONTENT);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(REDIS_KEY)).thenReturn(existingHash);

        DocEvent event = createEvent(DocOp.CREATE, CONTENT);
        boolean result = deduplicationService.checkAndTrack(event);

        assertThat(result).isFalse();
        // The existing hash must not be overwritten — no SET call
        verify(valueOps, never()).set(anyString(), anyString());
    }

    @Test
    @DisplayName("Updated content: returns true, Redis key updated with new hash")
    void updatedContent_shouldReprocessAndUpdateHash() {
        String oldContent = "Old content.";
        String newContent = "New and improved content.";
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(REDIS_KEY)).thenReturn(DeduplicationService.sha256(oldContent));

        DocEvent event = createEvent(DocOp.UPDATE, newContent);
        boolean result = deduplicationService.checkAndTrack(event);

        assertThat(result).isTrue();
        verify(valueOps).set(eq(REDIS_KEY), eq(DeduplicationService.sha256(newContent)));
        // New hash must differ from the old one (proves SHA-256 is content-sensitive)
        assertThat(DeduplicationService.sha256(newContent))
                .isNotEqualTo(DeduplicationService.sha256(oldContent));
    }

    @Test
    @DisplayName("DELETE event: always returns true, Redis key removed")
    void deleteEvent_shouldAlwaysProcessAndRemoveRedisKey() {
        DocEvent event = createEvent(DocOp.DELETE, "");

        boolean result = deduplicationService.checkAndTrack(event);

        assertThat(result).isTrue();
        verify(redisTemplate).delete(REDIS_KEY);
        // No hash check for DELETE — opsForValue() should never be called
        verify(redisTemplate, never()).opsForValue();
    }

    @Test
    @DisplayName("SHA-256 is deterministic and content-sensitive")
    void sha256_isDeterministicAndContentSensitive() {
        String hash1 = DeduplicationService.sha256("hello");
        String hash2 = DeduplicationService.sha256("hello");
        String hash3 = DeduplicationService.sha256("Hello");  // different capitalisation

        assertThat(hash1).isEqualTo(hash2);           // deterministic
        assertThat(hash1).isNotEqualTo(hash3);        // content-sensitive
        assertThat(hash1).hasSize(64);                // SHA-256 = 32 bytes = 64 hex chars
    }

    // ------------------------------------------------------------------

    private DocEvent createEvent(DocOp op, String content) {
        return new DocEvent(DOC_ID, "test-source", content, Instant.now().toString(), op);
    }
}
