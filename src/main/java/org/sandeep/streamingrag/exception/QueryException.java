package org.sandeep.streamingrag.exception;

/**
 * Thrown when the query pipeline cannot produce an answer
 * (e.g. no relevant chunks found above the minimum score threshold).
 * Results in a 200 response with a hedged answer — not a 4xx/5xx —
 * because "no information found" is a valid, expected outcome.
 */
public class QueryException extends RuntimeException {
    public QueryException(String message) { super(message); }
}
