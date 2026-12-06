package com.hcltech.sample.reactive.webflux.service;

import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Service
@Slf4j
public class S3DummyStorageService {
    public Mono<String> uploadFile(@NonNull String fileName, @NonNull byte[] fileContent) {
        return Mono.delay(Duration.ofMillis(500)).then(Mono.fromSupplier(() -> {
            log.info("File uploaded to S3: {}", fileName);
            // Simulate file upload logic here
            return "s3://dummy-bucket/" + fileName;
        }));
    }
}
