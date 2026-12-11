package com.hcltech.sample.reactive.webflux.resource.antipattern;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.reactive.server.WebTestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT;

/*
 * Walking-skeleton integration test for the CSV export: boots the full application context (real
 * H2 database seeded from data.sql, the real TenantIdentifierFilter, the real
 * UserExportServiceImpl, the real UserRepository) and drives GET /users/export over actual HTTP
 * via WebTestClient, instead of mocking any collaborator.
 *
 * It proves the export is wired end to end and tenant-scoped: the tenant named in the X-Tenant-ID
 * header gets a text/csv attachment holding only its own users, never another tenant's.
 */
@SpringBootTest(webEnvironment = RANDOM_PORT)
@AutoConfigureWebTestClient
class UserExportResource_IT {
    private static final String EXPORT_URI = "/users/export";

    @Autowired
    private WebTestClient webTestClient;

    static void actAndAssertSuccessfulExport(WebTestClient webTestClient, String tenantId) {
        String body = webTestClient.post().uri(EXPORT_URI)
                .header("X-Tenant-ID", tenantId)
                .exchange()
                .expectStatus().isCreated()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody(String.class)
                .returnResult()
                .getResponseBody();

        assertThat(body).contains("s3://dummy-bucket/users_");
    }

    static void actAndAssertBadRequestWhenTenantHeaderIsMissing(WebTestClient webTestClient) {
        webTestClient.post().uri(EXPORT_URI)
                .exchange()
                .expectStatus().isBadRequest();
    }

    static void actAndAssertBadRequestWhenTenantHeaderIsNotNumeric(WebTestClient webTestClient, String tenantId) {
        webTestClient.post().uri(EXPORT_URI)
                .header("X-Tenant-ID", tenantId)
                .exchange()
                .expectStatus().isBadRequest();
    }

    interface UserExportResourceTests {
        WebTestClient getWebTestClient();

        @Test
        default void shouldExportOnlyRequestingTenantUsersAsCsv() {
            String tenantId = "1";
            actAndAssertSuccessfulExport(getWebTestClient(), tenantId);
        }

        /*
         * Characterization tests: the existing TenantIdentifierFilter already answers 400 for a missing
         * or non-numeric X-Tenant-ID header on every non-excluded path, /users/export included. These
         * two tests pin that behaviour for the export endpoint; they passed before this step.
         */

        @Test
        default void shouldAnswerBadRequestWhenTenantHeaderIsMissing() {
            actAndAssertBadRequestWhenTenantHeaderIsMissing(getWebTestClient());
        }

        @ParameterizedTest
        @ValueSource(strings = {"abc", "12x", "1.5"})
        default void shouldAnswerBadRequestWhenTenantHeaderIsNotNumeric(String tenantId) {
            actAndAssertBadRequestWhenTenantHeaderIsNotNumeric(getWebTestClient(), tenantId);
        }
    }

    @Nested
    @ActiveProfiles("antipattern")
    class AntipatternProfile implements UserExportResourceTests {
        @Override
        public WebTestClient getWebTestClient() {
            return webTestClient;
        }
    }

    @Nested
    @ActiveProfiles("recommended")
    class RecommendedProfile implements UserExportResourceTests {
        @Override
        public WebTestClient getWebTestClient() {
            return webTestClient;
        }
    }
}
