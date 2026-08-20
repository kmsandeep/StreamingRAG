package org.sandeep.streamingrag.model;

/**
 * Operation type for a document event.
 *
 * - CREATE : new document, chunk + embed + upsert to vector DB
 * - UPDATE : content changed; delete all existing chunks for doc_id, re-chunk and re-embed
 * - DELETE : document removed; delete all chunks where payload.doc_id == doc_id
 *
 * The consumer handles each op distinctly. UPDATE is NOT treated as a delta —
 * we tombstone all old chunks first because chunk boundaries may shift when
 * content changes, making per-chunk diffing unreliable and complex.
 */
public enum DocOp {
    CREATE,
    UPDATE,
    DELETE
}
