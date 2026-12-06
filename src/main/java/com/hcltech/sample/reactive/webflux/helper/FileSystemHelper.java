package com.hcltech.sample.reactive.webflux.helper;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.nio.file.Files;
import java.nio.file.Path;

@Component
public class FileSystemHelper {
    @Value("${file.temp.dir:#{systemProperties['java.io.tmpdir']}}")
    private String tempDir;

    public Mono<Path> getTemporaryFilePath(String targetFileName) {
        return Mono.fromCallable(() -> {
            String tempFile = String.format("%s/%s", tempDir, targetFileName);
            Path tempFilePath = Path.of(tempFile);
            Files.createDirectories(tempFilePath.getParent());
            return tempFilePath;
        });
    }

    public Mono<byte[]> readFileBytes(Path filePath) {
        return Mono.fromCallable(() -> Files.readAllBytes(filePath));
    }
}
