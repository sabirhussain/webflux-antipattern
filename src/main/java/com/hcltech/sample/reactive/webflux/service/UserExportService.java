package com.hcltech.sample.reactive.webflux.service;

import reactor.core.publisher.Mono;

public interface UserExportService {
    Mono<String> exportUsersAsCsv(String targetFileName);
}
