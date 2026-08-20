package org.sandeep.streamingrag.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.model.DocEvent;
import org.sandeep.streamingrag.model.DocOp;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Redis-backed content-hash deduplication for incoming document events.
 *
 * Key schema:  dedup:{doc_id}
 * Value:       SHA-256 hex string of the document content
 *
 * Why SHA-256 content hash instead of offset tracking?
 *   Kafka offset tracking prevents re-processing the same message offset, but doesn't
 *   help when the producer re-publishes the same document content with a new event
 *   (e.g., a source system that republishes all docs on startup). SHA-256 on content
 *   catches semantic duplicates regardless of their Kafka position.
 *
 * Atomicity note — GET + SET is not atomic here:
 *   This is safe because all events for a given doc_id share the same Kafka partition
 *   (partition key = doc_id), and a consumer group processes each partition on a single
 *   thread. There is no concurrent access to the same doc_id hash entry. No Redis SETNX
 *   or Lua script is needed.
 *
 * DELETE handling:
 *   DELETE events carry no meaningful content; skipping the hash check and unconditionally
 *   deleting the Redis key ensures a subsequent CREATE for the same doc_id is always
 *   treated as new (correct behaviour after a delete-then-recreate cycle).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DeduplicationService {

    static final String KEY_PREFIX = "dedup:";

    private final StringRedisTemplate redisTemplate;

    /**
     * Checks whether this event represents new or changed content.
     *
     * Side effects:
     *   - CREATE/UPDATE, new/changed content: sets Redis key to new hash → returns true
     *   - CREATE/UPDATE, same content:        no Redis write                → returns false
     *   - DELETE:                             deletes Redis key             → returns true (always process)
     *
     * @param event the incoming document event
     * @return true if the event should be processed (new, changed, or DELETE),
     *         false if the content is unchanged and processing can be skipped
     */
    public boolean checkAndTrack(DocEvent event) {
        if (event.op() == DocOp.DELETE) {
            redisTemplate.delete(KEY_PREFIX + event.docId());
            log.debug("[DEDUP] DELETE doc_id={} — Redis key removed", event.docId());
            return true;
        }

        String newHash = sha256(event.content());
        String existingHash = redisTemplate.opsForValue().get(KEY_PREFIX + event.docId());

        if (newHash.equals(existingHash)) {
            log.debug("[DEDUP] doc_id={} op={} — content hash unchanged, will skip", event.docId(), event.op());
            return false;
        }

        redisTemplate.opsForValue().set(KEY_PREFIX + event.docId(), newHash);
        log.debug("[DEDUP] doc_id={} op={} — new/changed content, Redis hash updated", event.docId(), event.op());
        return true;
    }

    /**
     * Computes the hex-encoded SHA-256 digest of the given string.
     *
     * SHA-256 collision probability (birthday bound) ≈ 2^-64 for any realistic document
     * corpus, so treating equal hashes as equal content is safe in practice.
     *
     * The digest is computed over UTF-8 bytes. Leading/trailing whitespace is NOT stripped —
     * a document with an extra newline is legitimately a different version.
     */
    static String sha256(String content) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashBytes = digest.digest(
                    (content == null ? "" : content).getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(hashBytes.length * 2);
            for (byte b : hashBytes) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is mandated by the Java spec — this branch is unreachable
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
