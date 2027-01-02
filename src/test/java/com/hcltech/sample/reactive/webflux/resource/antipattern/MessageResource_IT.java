package com.hcltech.sample.reactive.webflux.resource.antipattern;

import com.hcltech.sample.reactive.webflux.dto.CryptoRequest;
import com.hcltech.sample.reactive.webflux.exception.CryptoException;
import com.hcltech.sample.reactive.webflux.filter.HeaderResolver;
import com.hcltech.sample.reactive.webflux.filter.policy.TenantIdentifierExclusionPolicy;
import com.hcltech.sample.reactive.webflux.service.CryptoService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.net.URI;
import java.util.stream.Stream;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.when;

@WebFluxTest(MessageResource.class)
@Import({TenantIdentifierExclusionPolicy.class, HeaderResolver.class})
@ActiveProfiles("antipattern")
@Execution(ExecutionMode.SAME_THREAD)
class MessageResource_IT {
    private final CryptoRequest request = new CryptoRequest("test message", "P@55w0rd");
    private final URI encryptMessageUri = URI.create("/messages?operation=encrypt");
    private final URI decryptMessageUri = URI.create("/messages?operation=decrypt");

    @Autowired
    private WebTestClient testClient;
    @MockitoBean
    private CryptoService cryptoService;

    static Stream<CryptoRequest> invalidInputProvider() {
        return Stream.of(new CryptoRequest(null, null), new CryptoRequest("", null),
                new CryptoRequest(null, ""), new CryptoRequest("", ""),
                new CryptoRequest("  ", "  "));
    }

    @Test
    void shouldReturnEncryptedMessage() {
        String encryptedMessage = "encrypted message";
        when(cryptoService.encrypt(anyString(), anyString())).thenReturn(encryptedMessage);
        testClient.post()
                .uri(encryptMessageUri)
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class).isEqualTo(encryptedMessage);
    }

    @ParameterizedTest
    @MethodSource("invalidInputProvider")
    void shouldFailEncryptMessageWhenInvalidInput(CryptoRequest invalidRequest) {
        testClient.post()
                .uri(encryptMessageUri)
                .bodyValue(invalidRequest)
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.UNPROCESSABLE_CONTENT);
    }

    @Test
    void shouldFailEncryptMessageWhenEncryptionFails() {
        doAnswer(invocation -> {
            throw new CryptoException("Encryption failed", new RuntimeException("Encryption error"));
        }).when(cryptoService).encrypt(anyString(), anyString());
        testClient.post()
                .uri(encryptMessageUri)
                .bodyValue(request)
                .exchange()
                .expectStatus().is5xxServerError();
    }

    @Test
    void shouldReturnDecryptedMessage() {
        String decryptedMessage = "decrypted message";
        when(cryptoService.decrypt(anyString(), anyString())).thenReturn(decryptedMessage);
        testClient.post()
                .uri(decryptMessageUri)
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class).isEqualTo(decryptedMessage);
    }

    @Test
    void shouldReturnBadRequestForInvalidOperation() {
        testClient.post()
                .uri(uriBuilder -> uriBuilder.path("/messages").queryParam("operation", "invalid").build())
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest();
    }

    @ParameterizedTest
    @MethodSource("invalidInputProvider")
    void shouldFailDecryptMessageWhenInvalidInput(CryptoRequest invalidRequest) {
        testClient.post()
                .uri(decryptMessageUri)
                .bodyValue(invalidRequest)
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.UNPROCESSABLE_CONTENT);
    }
}
