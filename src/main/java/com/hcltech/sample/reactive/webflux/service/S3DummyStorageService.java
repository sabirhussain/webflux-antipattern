package com.hcltech.sample.reactive.webflux.service;

import com.hcltech.sample.reactive.webflux.dto.S3File;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Service
@Slf4j
public class S3DummyStorageService {
    public Mono<S3File> uploadFile(@NonNull String fileName, @NonNull byte[] fileContent) {
        return Mono.delay(Duration.ofMillis(500)).then(Mono.fromSupplier(() -> {
            log.info("File uploaded to S3: {}", fileName);
            // Simulate file upload logic here
            return new S3File("s3://dummy-bucket/" + fileName, "dummy-checksum");
        }));
    }
}
