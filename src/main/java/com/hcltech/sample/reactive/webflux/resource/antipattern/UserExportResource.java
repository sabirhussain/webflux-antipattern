package com.hcltech.sample.reactive.webflux.resource.antipattern;

import com.hcltech.sample.reactive.webflux.annotation.AntiPattern;
import com.hcltech.sample.reactive.webflux.service.UserExportService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/users/export")
@RequiredArgsConstructor
@AntiPattern
public class UserExportResource {
    private final UserExportService userExportService;

    @Operation(parameters = {@Parameter(ref = "#/components/parameters/TenantHeader")})
    @GetMapping
    public Mono<ResponseEntity<String>> exportUsers() {
        return userExportService.exportUsersAsCsv(generateFileName())
                .map(uri -> ResponseEntity.ok()
                        .contentType(MediaType.TEXT_PLAIN)
                        .body(uri));
    }

    private String generateFileName() {
        return String.format("users_%d.csv", System.currentTimeMillis());
    }
}
