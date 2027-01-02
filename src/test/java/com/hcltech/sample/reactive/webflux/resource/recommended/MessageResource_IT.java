package com.hcltech.sample.reactive.webflux.resource.recommended;

import com.hcltech.sample.reactive.webflux.dto.CryptoRequest;
import com.hcltech.sample.reactive.webflux.service.CryptoService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.net.URI;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;

@WebFluxTest(MessageResource.class)
@Import(MessageResourceTestConfiguration.class)
@ActiveProfiles("recommended")
class MessageResource_IT {
    private final CryptoRequest request = new CryptoRequest("test message", "P@55w0rd");
    private final URI encryptMessageUri = URI.create("/messages?operation=encrypt");
    private final URI decryptMessageUri = URI.create("/messages?operation=decrypt");

    @Autowired
    private WebTestClient testClient;
    @MockitoBean
    private CryptoService cryptoService;

    @Test
    void shouldRunEncryptMessageOnCpuWorkerThread() {
        String encryptedMessage = "encrypted message";
        AtomicReference<String> threadName = new AtomicReference<>();

        doAnswer(invocation -> {
            threadName.set(Thread.currentThread().getName());
            return encryptedMessage;
        }).when(cryptoService).encrypt(anyString(), anyString());

        testClient.post()
                .uri(encryptMessageUri)
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class).isEqualTo(encryptedMessage);

        assertThat(threadName.get()).startsWith("cpu-core-worker");
    }
}
