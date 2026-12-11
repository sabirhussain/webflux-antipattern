package com.hcltech.sample.reactive.webflux.service;

import com.hcltech.sample.reactive.webflux.dto.S3File;
import reactor.core.publisher.Mono;

public interface UserExportService {
    Mono<S3File> exportUsersAsCsv(String targetFileName);
}
