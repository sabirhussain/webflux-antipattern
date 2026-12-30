package com.hcltech.sample.reactive.webflux.service.recommended;

import com.hcltech.sample.reactive.webflux.annotation.Recommended;
import com.hcltech.sample.reactive.webflux.ctx.TenantContext;
import com.hcltech.sample.reactive.webflux.dto.S3File;
import com.hcltech.sample.reactive.webflux.dto.UserDto;
import com.hcltech.sample.reactive.webflux.exception.DataExportException;
import com.hcltech.sample.reactive.webflux.exception.EntityNotFoundException;
import com.hcltech.sample.reactive.webflux.exception.TenantContextMissingException;
import com.hcltech.sample.reactive.webflux.helper.FileSystemHelper;
import com.hcltech.sample.reactive.webflux.helper.UserExportHelper;
import com.hcltech.sample.reactive.webflux.repository.UserExportRepository;
import com.hcltech.sample.reactive.webflux.service.S3DummyStorageService;
import com.hcltech.sample.reactive.webflux.service.UserExportService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

@Service
@RequiredArgsConstructor
@Recommended
@Slf4j
public class UserExportServiceImpl implements UserExportService {
    //FIXME: externalize to properties file
    private static final String HEADER_RECORD = "id,tenantId,username,email,createdAt,updatedAt";
    private static final int BUFFER_SIZE = 1024 * 1024; // 1 MB
    private static final int FLUSH_INTERVAL = 1000; // flush every 1000 records

    private final UserExportRepository userExportRepository;
    private final S3DummyStorageService storageService;
    private final FileSystemHelper fileSystemHelper;
    private final UserExportHelper userExportHelper;
    private final Scheduler userExportServiceScheduler;

    /**
     * FIXME: Since this is for backpressure demonstration, PII issue in the exported CSV like user's email is not addressed here.
     * FIXME: Also temp file cleanup is not handled here.
     */
    @Override
    public Mono<S3File> exportUsersAsCsv(String targetFileName) {
        return getTenantIdFromContext()
                .doOnNext(tenantId -> log.info("Tenant ID from context: {}", tenantId))
                .flatMap(tenantId -> fileSystemHelper.getTemporaryFilePath(targetFileName)
                        .flatMap(tempFilePath -> writeUsersToCsvFile(tempFilePath, tenantId)
                                .then(Mono.defer(() -> storageService.uploadFile(tempFilePath))))
                        .switchIfEmpty(Mono.error(new IllegalStateException("Upload returned empty")))
                );
    }

    private Mono<Void> writeUsersToCsvFile(Path tempFilePath, long tenantId) {
        return Mono.using(
                () -> openFileResources(tempFilePath),
                fileResources -> {
                    ByteBuffer buffer = fileResources.buffer;
                    FileChannel channel = fileResources.channel;

                    return Mono.fromRunnable(() -> writeHeader(channel, buffer)).then(
                            userExportRepository.findAllByTenantId(tenantId)
                                    /*
                                     * Thread boundary and backpressure in one operator.
                                     *
                                     * Thread: the repository is outside this class's control. Today it reads the JDBC cursor on userExportServiceScheduler,
                                     * but that could change (e.g. an async driver emitting on a Netty thread). publishOn guarantees that everything below
                                     * (mapping, blocking file writes, finalization and the Mono.using cleanup) runs on userExportServiceScheduler, whatever thread
                                     * the repository emits from.
                                     *
                                     * Backpressure: FLUSH_INTERVAL is the prefetch size. publishOn requests that many rows from upstream up front and replenishes
                                     * once 75% have been consumed, so demand propagated to the repository stays bounded.
                                     *
                                     * Note: backpressure only saves memory if the source produces on demand. Here it does (Flux.generate over a streaming JDBC cursor),
                                     * so at most ~FLUSH_INTERVAL rows are held at once. An eager source (e.g. loading the whole result into a List) would hold
                                     * every row regardless of this prefetch. Make sure the driver's fetch size / streaming mode is configured accordingly.
                                     *
                                     * Alternative: when subscribing manually, a custom BaseSubscriber gives explicit control over demand. Call request(n) in
                                     * hookOnSubscribe, then request the next batch in hookOnNext as items are processed. This is rarely needed inside a pipeline,
                                     * where operator-managed demand (publishOn prefetch, limitRate) is simpler and less error-prone.
                                     */
                                    .publishOn(userExportServiceScheduler, FLUSH_INTERVAL)
                                    .switchIfEmpty(Flux.error(new EntityNotFoundException(tenantId, "Users")))
                                    .map(UserDto::from).index()
                                    .concatMap(tuple -> Mono.fromRunnable(() ->
                                            writeUser(tuple.getT1(), tuple.getT2(), channel, buffer)
                                    )).then(Mono.fromRunnable(() ->
                                            finalizeCsvExport(tempFilePath, channel, buffer)
                                    )));
                },
                FileResources::close
        ).subscribeOn(userExportServiceScheduler).then();
    }

    private void finalizeCsvExport(Path tempFilePath, FileChannel channel, ByteBuffer buffer) {
        try {
            fileSystemHelper.flushBuffer(channel, buffer); //flushing any remaining data in the buffer
            channel.force(true);
            log.info("CSV file created at: {}", tempFilePath.toAbsolutePath());
        } catch (IOException ex) {
            throw new DataExportException("User Export: Failed to flush and force channel", ex);
        }
    }

    private void writeUser(long index, UserDto user, FileChannel channel, ByteBuffer buffer) {
        try {
            fileSystemHelper.writeLine(channel, buffer, userExportHelper.toCsv(user));

            if ((index + 1) % FLUSH_INTERVAL == 0) {
                fileSystemHelper.flushBuffer(channel, buffer);
                channel.force(false);
            }
        } catch (IOException ex) {
            throw new DataExportException("User export: Failed to write line", ex);
        }
    }

    private void writeHeader(FileChannel channel, ByteBuffer buffer) {
        try {
            fileSystemHelper.writeLine(channel, buffer, HEADER_RECORD);
        } catch (IOException ex) {
            throw new DataExportException("User export: Failed to write header", ex);
        }
    }

    //FIXME: duplicate code, also present in UserServiceImpl, consider refactoring to a common utility class
    private Mono<Long> getTenantIdFromContext() {
        return Mono.deferContextual(ctx -> Mono.justOrEmpty(ctx.<TenantContext>getOrEmpty(TenantContext.class))
                .map(TenantContext::tenantId)
                .switchIfEmpty(Mono.error(new TenantContextMissingException("Tenant context is missing"))));
    }

    private FileResources openFileResources(Path filePath) throws IOException {
        FileChannel channel = FileChannel.open(filePath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
        ByteBuffer buffer = ByteBuffer.allocate(BUFFER_SIZE);
        return new FileResources(channel, buffer);
    }

    private record FileResources(FileChannel channel, ByteBuffer buffer) {
        void close() {
            try {
                if (buffer != null) {
                    buffer.clear();
                }
                if (channel != null) {
                    channel.close();
                }
                log.debug("File resources released...");
            } catch (IOException e) {
                log.warn("FileResource close failed: {}", e.getLocalizedMessage());
            }
        }
    }
}
