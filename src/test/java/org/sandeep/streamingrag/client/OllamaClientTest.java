package org.sandeep.streamingrag.client;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.sandeep.streamingrag.config.OllamaConfig;
import org.sandeep.streamingrag.exception.OllamaException;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;

@ExtendWith(MockitoExtension.class)
class OllamaClientTest {

    private MockRestServiceServer mockServer;
    private OllamaClient ollamaClient;

    @Mock
    private OllamaConfig config;

    private static final String BASE_URL = "http://ollama:11434";

    @BeforeEach
    void setUp() {
        when(config.getBaseUrl()).thenReturn(BASE_URL);
        when(config.getModel()).thenReturn("llama3.2:3b");
        when(config.getMaxTokens()).thenReturn(1024);

        RestTemplate restTemplate = new RestTemplate();
        mockServer = MockRestServiceServer.createServer(restTemplate);
        ollamaClient = new OllamaClient(restTemplate, config);
    }

    @Test
    @DisplayName("Successful chat returns extracted content")
    void chat_returnsExtractedContent() {
        mockServer.expect(requestTo(BASE_URL + "/v1/chat/completions"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andRespond(withSuccess("""
                        {
                          "choices": [{
                            "message": {
                              "role": "assistant",
                              "content": "Kafka uses partition keys for ordering."
                            }
                          }]
                        }
                        """, MediaType.APPLICATION_JSON));

        String result = ollamaClient.chat("System prompt", "User message");
        assertThat(result).isEqualTo("Kafka uses partition keys for ordering.");
        mockServer.verify();
    }

    @Test
    @DisplayName("Non-2xx response throws OllamaException")
    void non2xxResponse_throwsOllamaException() {
        mockServer.expect(requestTo(BASE_URL + "/v1/chat/completions"))
                .andRespond(withServerError());

        assertThatThrownBy(() -> ollamaClient.chat("sys", "user"))
                .isInstanceOf(OllamaException.class);
    }

    @Test
    @DisplayName("Empty choices list throws OllamaException")
    void emptyChoices_throwsOllamaException() {
        mockServer.expect(requestTo(BASE_URL + "/v1/chat/completions"))
                .andRespond(withSuccess(
                        "{\"choices\": []}",
                        MediaType.APPLICATION_JSON
                ));

        assertThatThrownBy(() -> ollamaClient.chat("sys", "user"))
                .isInstanceOf(OllamaException.class)
                .hasMessageContaining("no choices");
    }
}
