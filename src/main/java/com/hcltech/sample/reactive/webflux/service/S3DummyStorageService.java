package com.hcltech.sample.reactive.webflux.service;

import com.hcltech.sample.reactive.webflux.dto.S3File;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

@Service
@Slf4j
public class S3DummyStorageService {
    public Mono<S3File> uploadFile(@NonNull Path file) {
        return Mono.delay(Duration.ofMillis(500)).then(Mono.fromCallable(() -> {
            String fileName = file.getFileName().toString();
            log.info("File uploaded to S3: {}", fileName);

            try (InputStream is = Files.newInputStream(file)) {
                // Simulate file upload logic here
            }

            return new S3File("s3://dummy-bucket/" + fileName, "dummy-checksum");
        })).subscribeOn(Schedulers.boundedElastic());
    }
}
