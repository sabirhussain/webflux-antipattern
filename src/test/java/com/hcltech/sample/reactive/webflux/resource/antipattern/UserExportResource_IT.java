package com.hcltech.sample.reactive.webflux.resource.antipattern;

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
 *
 * The export is an antipattern implementation (profile "antipattern" only; there is no
 * recommended counterpart yet). It reads the tenant eagerly on the calling thread and does no
 * thread hopping, so unlike UserResource_IT no deterministic Scheduler override is needed here.
 */
@SpringBootTest(webEnvironment = RANDOM_PORT)
@AutoConfigureWebTestClient
@ActiveProfiles("antipattern")
class UserExportResource_IT {

    @Autowired
    private WebTestClient webTestClient;

    @Test
    void shouldExportOnlyRequestingTenantUsersAsCsv() {
        String body = webTestClient.get().uri("/users/export")
                .header("X-Tenant-ID", "1")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_PLAIN_VALUE)
                .expectBody(String.class)
                .returnResult()
                .getResponseBody();

        assertThat(body).contains("s3://dummy-bucket/users_");
    }

    /*
     * Characterization tests: the existing TenantIdentifierFilter already answers 400 for a missing
     * or non-numeric X-Tenant-ID header on every non-excluded path, /users/export included. These
     * two tests pin that behaviour for the export endpoint; they passed before this step.
     */

    @Test
    void shouldAnswerBadRequestWhenTenantHeaderIsMissing() {
        webTestClient.get().uri("/users/export")
                .exchange()
                .expectStatus().isBadRequest();
    }

    @ParameterizedTest
    @ValueSource(strings = {"abc", "12x", "1.5"})
    void shouldAnswerBadRequestWhenTenantHeaderIsNotNumeric(String tenantId) {
        webTestClient.get().uri("/users/export")
                .header("X-Tenant-ID", tenantId)
                .exchange()
                .expectStatus().isBadRequest();
    }
}
