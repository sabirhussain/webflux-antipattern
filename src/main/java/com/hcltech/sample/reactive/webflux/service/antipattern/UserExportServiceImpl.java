package com.hcltech.sample.reactive.webflux.service.antipattern;

import com.hcltech.sample.reactive.webflux.annotation.AntiPattern;
import com.hcltech.sample.reactive.webflux.ctx.TenantContext;
import com.hcltech.sample.reactive.webflux.ctx.TenantContextHolder;
import com.hcltech.sample.reactive.webflux.dto.S3File;
import com.hcltech.sample.reactive.webflux.dto.UserDto;
import com.hcltech.sample.reactive.webflux.exception.TenantContextMissingException;
import com.hcltech.sample.reactive.webflux.helper.FileSystemHelper;
import com.hcltech.sample.reactive.webflux.helper.UserExportHelper;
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
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicInteger;

@Service
@RequiredArgsConstructor
@AntiPattern
@Slf4j
public class UserExportServiceImpl implements UserExportService {
    //FIXME: externalize to properties file
    private static final String HEADER_RECORD = "id,tenantId,username,email,createdAt,updatedAt";
    private static final int BUFFER_SIZE = 8 * 1024 * 1024; // 8 MB
    private static final int FLUSH_INTERVAL = 1000; // flush every 1000 records

    private final UserExportRepository userExportRepository;
    private final S3DummyStorageService storageService;
    private final FileSystemHelper fileSystemHelper;
    private final UserExportHelper userExportHelper;
    private final Scheduler userExportServiceScheduler;

    @Override
    public Mono<S3File> exportUsersAsCsv(@NonNull final String targetFileName) {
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
                        fileSystemHelper.writeLine(channel, buffer, HEADER_RECORD);
                        AtomicInteger unflushedRecords = new AtomicInteger(0);

                        return userExportRepository.findAllByTenantId(tenantId).map(UserDto::from)
                                .flatMap(user -> Mono.fromCallable(() -> {
                                    fileSystemHelper.writeLine(channel, buffer, userExportHelper.toCsv(user));
                                    int currentUnflushedRecords = unflushedRecords.incrementAndGet();

                                    if (currentUnflushedRecords >= FLUSH_INTERVAL) {
                                        fileSystemHelper.flushBuffer(channel, buffer);
                                        channel.force(false);
                                        unflushedRecords.set(0);
                                    }

                                    return true;
                                })).then(Mono.fromCallable(() -> {
                                    fileSystemHelper.flushBuffer(channel, buffer);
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
}
