package com.hcltech.sample.reactive.webflux.service.antipattern;

import com.hcltech.sample.reactive.webflux.annotation.AntiPattern;
import com.hcltech.sample.reactive.webflux.ctx.TenantContext;
import com.hcltech.sample.reactive.webflux.ctx.TenantContextHolder;
import com.hcltech.sample.reactive.webflux.dto.UserDto;
import com.hcltech.sample.reactive.webflux.exception.TenantContextMissingException;
import com.hcltech.sample.reactive.webflux.helper.FileSystemHelper;
import com.hcltech.sample.reactive.webflux.repository.UserExportRepository;
import com.hcltech.sample.reactive.webflux.service.S3DummyStorageService;
import com.hcltech.sample.reactive.webflux.service.UserExportService;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

@Service
@RequiredArgsConstructor
@AntiPattern
@Slf4j
public class UserExportServiceImpl implements UserExportService {
    private static final String HEADER_RECORD = "id,tenantId,username,email,createdAt,updatedAt";
    private static final Pattern CSV_SPECIAL_CHARACTERS = Pattern.compile("[,\"\r\n]");
    private static final int BUFFER_SIZE = 8 * 1024 * 1024; // 8 MB
    private static final int FLUSH_INTERVAL = 1000; // flush every 1000 records

    private final UserExportRepository userExportRepository;
    private final S3DummyStorageService storageService;
    private final FileSystemHelper fileSystemHelper;
    private final Scheduler userExportServiceScheduler;

    @Override
    public Mono<String> exportUsersAsCsv(@NonNull final String targetFileName) {
        return Mono.defer(() -> Mono.justOrEmpty(TenantContextHolder.getContext()))
                .switchIfEmpty(Mono.error(new TenantContextMissingException("Tenant context is missing")))
                .map(TenantContext::tenantId).doOnNext(tenantId -> log.info("Tenant ID from context: {}", tenantId))
                .flatMap(tenantId -> fileSystemHelper.getTemporaryFilePath(targetFileName)
                        .flatMap(tempFilePath -> writeUsersToCsvFile(tempFilePath, tenantId)
                                .then(fileSystemHelper.readFileBytes(tempFilePath)))
                        .flatMap(bytes -> storageService.uploadFile(targetFileName, bytes)
                                .switchIfEmpty(Mono.error(new IllegalStateException("Upload returned empty"))))
                ).subscribeOn(userExportServiceScheduler);
    }

    private Mono<Void> writeUsersToCsvFile(Path tempFilePath, long tenantId) {
        return Mono.using(() -> FileChannel.open(tempFilePath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING),
                channel -> {
                    try {
                        ByteBuffer buffer = ByteBuffer.allocateDirect(BUFFER_SIZE);
                        writeLine(channel, buffer, HEADER_RECORD);
                        AtomicInteger unflushedRecords = new AtomicInteger(0);

                        return userExportRepository.findAllByTenantId(tenantId).map(UserDto::from)
                                .flatMap(user -> Mono.fromCallable(() -> {
                                    writeLine(channel, buffer, toRecord(user));
                                    int currentUnflushedRecords = unflushedRecords.incrementAndGet();

                                    if (currentUnflushedRecords >= FLUSH_INTERVAL) {
                                        flushBuffer(channel, buffer);
                                        channel.force(false);
                                        unflushedRecords.set(0);
                                    }

                                    return true;
                                })).then(Mono.fromCallable(() -> {
                                    flushBuffer(channel, buffer);
                                    channel.force(true);
                                    log.info("CSV file created at: {}", tempFilePath.toAbsolutePath());
                                    return true;
                                })).then();
                    } catch (IOException e) {
                        return Mono.error(e);
                    }
                },
                channel -> {
                    try {
                        channel.close();
                    } catch (IOException e) {
                        throw Exceptions.propagate(e);
                    }
                });
    }

    private String toRecord(UserDto user) {
        return String.join(",", String.valueOf(user.id()), String.valueOf(user.tenantId()), escape(user.username()),
                escape(user.email()), user.createdAt(), user.updatedAt());
    }

    // RFC 4180: a field holding a comma, double quote, CR or LF is wrapped in double quotes and
    // every embedded double quote is doubled. A missing (null) value is an empty field.
    private String escape(String field) {
        if (field == null) {
            return "";
        }
        if (!CSV_SPECIAL_CHARACTERS.matcher(field).find()) {
            return field;
        }
        return '"' + field.replace("\"", "\"\"") + '"';
    }

    private void writeLine(FileChannel channel, ByteBuffer buffer, String line) throws IOException {
        byte[] bytes = String.format("%s%s", line, System.lineSeparator()).getBytes(StandardCharsets.UTF_8);

        if (buffer.remaining() < bytes.length) {
            flushBuffer(channel, buffer);
        }

        buffer.put(bytes);
    }

    private void flushBuffer(FileChannel channel, ByteBuffer buffer) throws IOException {
        buffer.flip();

        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }

        buffer.clear();
    }
}
