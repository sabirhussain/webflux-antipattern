package com.hcltech.sample.reactive.webflux.resource;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.reactive.server.WebTestClient;

import javax.sql.DataSource;
import java.sql.SQLException;

import static org.mockito.Mockito.doThrow;
import static org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT;

@SpringBootTest(webEnvironment = RANDOM_PORT)
@AutoConfigureWebTestClient
class UserExportResource_5xxError_IT {
    @MockitoSpyBean
    private DataSource dataSource;

    @Autowired
    private WebTestClient webTestClient;

    static void actAndAssert5xxServerError(WebTestClient webTestClient) throws Exception {
        webTestClient.post().uri("/users/export")
                .header("X-Tenant-ID", "-9")
                .exchange()
                .expectStatus().is5xxServerError();
    }

    @Nested
    @ActiveProfiles("antipattern")
    class AntipatternProfile {

        @Test
        void shouldAnswerInternalServerErrorWhenConnectionIsUnavailable() throws Exception {
            doThrow(new SQLException("Connection unavailable")).when(dataSource).getConnection();
            actAndAssert5xxServerError(webTestClient);
        }
    }

    @Nested
    @ActiveProfiles("recommended")
    class RecommendedProfile {

        @Test
        void shouldAnswerInternalServerErrorWhenConnectionIsUnavailable() throws Exception {
            doThrow(new SQLException("Connection unavailable")).when(dataSource).getConnection();
            actAndAssert5xxServerError(webTestClient);
        }
    }
}
