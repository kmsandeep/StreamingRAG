package org.sandeep.streamingrag.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.sandeep.streamingrag.model.ScoredPoint;

import java.lang.reflect.Field;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PromptBuilderTest {

    private PromptBuilder builder;

    @BeforeEach
    void setUp() throws Exception {
        builder = new PromptBuilder();
        setField(builder, "maxContextChars", 500);  // small budget to test truncation
    }

    private static void setField(Object target, String name, int value) throws Exception {
        Field f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        f.setInt(target, value);
    }

    private static ScoredPoint point(String docId, String text, float score) {
        return new ScoredPoint(docId, docId + "_0", 0, "test", text, score);
    }

    @Test
    @DisplayName("System prompt contains grounding instruction")
    void systemPrompt_containsGroundingInstruction() {
        PromptBuilder.PromptParts parts = builder.build("What is Kafka?", List.of(
                point("doc-1", "Kafka is a distributed event log.", 0.9f)
        ));
        assertThat(parts.systemPrompt()).contains("ONLY the context provided");
        assertThat(parts.systemPrompt()).contains("I don't have enough information");
    }

    @Test
    @DisplayName("User message contains doc_id and score of each result")
    void userMessage_containsDocIdAndScore() {
        PromptBuilder.PromptParts parts = builder.build("What is Qdrant?", List.of(
                point("kafka-guide", "Kafka uses partition keys.", 0.87f),
                point("qdrant-guide", "Qdrant is a vector database.", 0.91f)
        ));
        assertThat(parts.userMessage()).contains("kafka-guide");
        assertThat(parts.userMessage()).contains("qdrant-guide");
        assertThat(parts.userMessage()).containsAnyOf("0.870", "0.87");
        assertThat(parts.userMessage()).contains("Question: What is Qdrant?");
    }

    @Test
    @DisplayName("Context blocks are numbered starting at 1")
    void userMessage_blocksNumberedFromOne() {
        PromptBuilder.PromptParts parts = builder.build("Q?", List.of(
                point("a", "Text A", 0.9f),
                point("b", "Text B", 0.8f)
        ));
        assertThat(parts.userMessage()).contains("[1]");
        assertThat(parts.userMessage()).contains("[2]");
    }

    @Test
    @DisplayName("Context truncated when total chars exceed maxContextChars")
    void context_truncatedAtBudget() throws Exception {
        // Each block is ~100 chars; budget is 500 chars — expect truncation after ~5 blocks
        setField(builder, "maxContextChars", 150);
        String longText = "A".repeat(80);  // block ≈ 100 chars
        List<ScoredPoint> results = List.of(
                point("d1", longText, 0.9f),
                point("d2", longText, 0.8f),
                point("d3", longText, 0.7f)
        );
        PromptBuilder.PromptParts parts = builder.build("Q?", results);
        // Should not contain block 3 (truncated)
        assertThat(parts.userMessage()).doesNotContain("[3]");
    }

    @Test
    @DisplayName("Empty results list produces prompt with only the question")
    void emptyResults_promptContainsOnlyQuestion() {
        PromptBuilder.PromptParts parts = builder.build("What is Redis?", List.of());
        assertThat(parts.userMessage()).contains("Question: What is Redis?");
        assertThat(parts.userMessage()).doesNotContain("[1]");
    }
}

