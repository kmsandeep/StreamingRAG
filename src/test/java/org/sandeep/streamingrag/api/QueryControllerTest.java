package org.sandeep.streamingrag.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.sandeep.streamingrag.exception.OllamaException;
import org.sandeep.streamingrag.service.QueryService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Controller-layer tests using @WebMvcTest — no embedded Kafka, Redis, Qdrant, or Ollama.
 * QueryService is mocked so tests cover HTTP contract only (status codes, response structure,
 * validation, error handling).
 */
@WebMvcTest(QueryController.class)
@ActiveProfiles("query-api")
class QueryControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private QueryService queryService;

    private static final QueryResponse VALID_RESPONSE = new QueryResponse(
            "Kafka uses a partition key to route messages.",
            List.of(new QuerySource("kafka-guide", "kafka-guide_0", "docs", 0.91f)),
            350L
    );

    // -------------------------------------------------------------------------
    // Happy path
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("Valid question → 200 with answer and sources")
    void validQuestion_returns200WithAnswerAndSources() throws Exception {
        when(queryService.query(anyString())).thenReturn(VALID_RESPONSE);

        mockMvc.perform(post("/query")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new QueryRequest("What is a partition key?"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.answer").value("Kafka uses a partition key to route messages."))
                .andExpect(jsonPath("$.sources[0].docId").value("kafka-guide"))
                .andExpect(jsonPath("$.sources[0].score").value(0.91))
                .andExpect(jsonPath("$.queryLatencyMs").isNumber());
    }

    @Test
    @DisplayName("Hedged response (no docs found) → 200 with empty sources")
    void hedgedResponse_returns200WithEmptySources() throws Exception {
        QueryResponse hedged = new QueryResponse(
                "I don't have enough information to answer this based on the available documents.",
                List.of(), 120L
        );
        when(queryService.query(anyString())).thenReturn(hedged);

        mockMvc.perform(post("/query")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new QueryRequest("Something obscure"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.sources").isEmpty());
    }

    // -------------------------------------------------------------------------
    // Input validation
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("Blank question → 400 Bad Request")
    void blankQuestion_returns400() throws Exception {
        mockMvc.perform(post("/query")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"question\": \"\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Question over 1000 chars → 400 Bad Request")
    void questionTooLong_returns400() throws Exception {
        String longQuestion = "Q".repeat(1001);
        mockMvc.perform(post("/query")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new QueryRequest(longQuestion))))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Missing question field → 400 Bad Request")
    void missingQuestion_returns400() throws Exception {
        mockMvc.perform(post("/query")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest());
    }

    // -------------------------------------------------------------------------
    // Error handling
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("OllamaException from service → 502 Bad Gateway")
    void ollamaException_returns502() throws Exception {
        when(queryService.query(anyString())).thenThrow(new OllamaException("connection refused"));

        mockMvc.perform(post("/query")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new QueryRequest("What is Redis?"))))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.error").value("LLM service unavailable"));
    }

    @Test
    @DisplayName("Unexpected exception from service → 500")
    void unexpectedException_returns500() throws Exception {
        when(queryService.query(anyString()))
                .thenThrow(new RuntimeException("unexpected database error"));

        mockMvc.perform(post("/query")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new QueryRequest("What is Kafka?"))))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.error").value("Internal server error"));
    }
}
