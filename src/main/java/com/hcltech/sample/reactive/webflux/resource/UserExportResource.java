package com.hcltech.sample.reactive.webflux.resource;

import com.hcltech.sample.reactive.webflux.dto.S3File;
import com.hcltech.sample.reactive.webflux.service.UserExportService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.net.URI;

@RestController
@RequestMapping("/users/export")
@RequiredArgsConstructor
public class UserExportResource {
    private final UserExportService userExportService;

    @Operation(parameters = {@Parameter(ref = "#/components/parameters/TenantHeader")})
    @PostMapping
    public Mono<ResponseEntity<S3File>> exportUsers() {
        return userExportService.exportUsersAsCsv(generateFileName())
                .map(s3File -> ResponseEntity.created(URI.create(s3File.fileUrl()))
                        .body(s3File));
    }

    /**
     * JUST FOR DEMO PURPOSES: Generates a unique file name for the exported CSV file based on the current timestamp.
     *
     * @return A unique file name in the format "users_<timestamp>.csv".
     */
    private String generateFileName() {
        return String.format("users_%d.csv", System.currentTimeMillis());
    }
}
