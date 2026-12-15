package com.hcltech.sample.reactive.webflux.helper;

import lombok.NonNull;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

@Component
public class FileSystemHelper {
    @Value("${file.temp.dir:#{systemProperties['java.io.tmpdir']}}")
    private String tempDir;

    public Mono<Path> getTemporaryFilePath(@NonNull String targetFileName) {
        return Mono.fromCallable(() -> {
            String tempFile = String.format("%s/%s", tempDir, targetFileName);
            Path tempFilePath = Path.of(tempFile);
            Files.createDirectories(tempFilePath.getParent());
            return tempFilePath;
        });
    }

    public Mono<byte[]> readFileBytes(@NonNull Path filePath) {
        return Mono.fromCallable(() -> Files.readAllBytes(filePath));
    }

    public void writeLine(@NonNull FileChannel channel, @NonNull ByteBuffer buffer, @NonNull String line) throws IOException {
        byte[] bytes = String.format("%s%s", line, System.lineSeparator()).getBytes(StandardCharsets.UTF_8);

        if (buffer.remaining() < bytes.length) {
            flushBuffer(channel, buffer);
        }

        buffer.put(bytes);
    }

    public void flushBuffer(@NonNull FileChannel channel, @NonNull ByteBuffer buffer) throws IOException {
        buffer.flip();

        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }

        buffer.clear();
    }
}
