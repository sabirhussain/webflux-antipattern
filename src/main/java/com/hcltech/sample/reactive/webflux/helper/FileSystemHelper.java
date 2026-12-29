package com.hcltech.sample.reactive.webflux.helper;

import lombok.NonNull;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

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
            Path tempFilePath = Path.of(tempDir).resolve(targetFileName).normalize();
            Files.createDirectories(tempFilePath.getParent());
            return tempFilePath;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public void writeLine(@NonNull FileChannel channel, @NonNull ByteBuffer buffer, @NonNull String line) throws IOException {
        byte[] bytes = line.concat(StringUtils.CR).concat(StringUtils.LF).getBytes(StandardCharsets.UTF_8);
        int offset = 0;

        while (offset < bytes.length) {
            int length = Math.min(buffer.remaining(), bytes.length - offset);
            buffer.put(bytes, offset, length);
            offset += length;

            if (buffer.remaining() == 0) {
                flushBuffer(channel, buffer);
            }
        }
    }

    public void flushBuffer(@NonNull FileChannel channel, @NonNull ByteBuffer buffer) throws IOException {
        buffer.flip();

        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }

        buffer.clear();
    }
}
