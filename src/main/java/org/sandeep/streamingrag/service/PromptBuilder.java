package org.sandeep.streamingrag.service;

import lombok.extern.slf4j.Slf4j;
import org.sandeep.streamingrag.model.ScoredPoint;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Constructs the system + user message pair sent to the LLM.
 *
 * Design: numbered context blocks + explicit grounding instruction.
 *
 * Why a strict grounding prompt?
 *   Without it, Llama (and most LLMs) will blend retrieved context with
 *   parametric knowledge, making it impossible to verify whether the answer
 *   comes from the indexed documents. The prompt forces the model to cite
 *   or refuse, which is verifiable and honest.
 *
 * Context truncation:
 *   We cap total context at maxContextChars (~1500 tokens) to stay well
 *   inside llama3.2:3b's 4096-token context window, leaving ~2500 tokens
 *   for the question, answer, and system prompt. Blocks are added in
 *   descending score order (Qdrant already returns them ranked), so the
 *   most relevant context is never truncated.
 */
@Slf4j
@Component
public class PromptBuilder {

    static final String SYSTEM_PROMPT = """
            You are a precise question-answering assistant.
            Answer the question using ONLY the context provided below.
            If the context does not contain enough information to answer \
            the question, respond with exactly:
            "I don't have enough information to answer this based on the available documents."
            Do not speculate, invent facts, or use knowledge outside the provided context.
            Where possible, mention the doc_id of the source you used.
            """;

    /**
     * Approximate character budget for context blocks.
     * 6000 chars ≈ 1500 tokens (4 chars ≈ 1 token for English prose).
     * Configurable so tests can exercise truncation with small values.
     */
    @Value("${query.max-context-chars:6000}")
    int maxContextChars;

    /**
     * Immutable pair of (systemPrompt, userMessage) ready to send to the LLM.
     *
     * @param systemPrompt grounding instruction
     * @param userMessage  numbered context blocks + question
     */
    public record PromptParts(String systemPrompt, String userMessage) {}

    /**
     * Build a grounded prompt from retrieved chunks.
     *
     * @param question the user's question
     * @param results  Qdrant search results, already ranked by score descending
     * @return PromptParts ready for OllamaClient
     */
    public PromptParts build(String question, List<ScoredPoint> results) {
        var sb = new StringBuilder("Context:\n\n");
        int totalChars = 0;

        for (int i = 0; i < results.size(); i++) {
            ScoredPoint p = results.get(i);
            String block = "[%d] doc_id=%s  score=%.3f\n%s\n\n"
                    .formatted(i + 1, p.docId(), p.score(), p.text());

            if (totalChars + block.length() > maxContextChars) {
                log.debug("[PROMPT] Context budget reached at block {} of {} — truncating",
                        i + 1, results.size());
                break;
            }
            sb.append(block);
            totalChars += block.length();
        }

        sb.append("Question: ").append(question);

        log.debug("[PROMPT] Built prompt: {} context chars, {} block(s)", totalChars, results.size());
        return new PromptParts(SYSTEM_PROMPT, sb.toString());
    }
}
