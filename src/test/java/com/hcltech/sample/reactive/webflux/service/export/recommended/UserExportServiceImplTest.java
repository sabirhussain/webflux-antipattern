package com.hcltech.sample.reactive.webflux.service.export.recommended;

import com.hcltech.sample.reactive.webflux.ctx.TenantContext;
import com.hcltech.sample.reactive.webflux.dto.S3File;
import com.hcltech.sample.reactive.webflux.exception.EntityNotFoundException;
import com.hcltech.sample.reactive.webflux.exception.TenantContextMissingException;
import com.hcltech.sample.reactive.webflux.helper.UserExportHelper;
import com.hcltech.sample.reactive.webflux.model.User;
import com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase;
import com.hcltech.sample.reactive.webflux.service.recommended.UserExportServiceImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase.Constants.*;
import static com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase.Fixtures.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class UserExportServiceImplTest extends UserExportTestBase {
    @BeforeEach
    void setup() {
        UserExportHelper exportHelper = spy(UserExportHelper.class);
        userExportService = new UserExportServiceImpl(userExportRepository, storageService, fileSystemHelper, exportHelper, scheduler);
    }

    @Nested
    class SuccessfulExportTests {
        private final Stubs stubs = new Stubs();
        private final Verifiers verifiers = new Verifiers();

        @Test
        void shouldExportTenantUsersAsCsvAndReturnUploadedLocation() {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(
                    user(1L, TENANT_ID, "alice", "alice@example.com"),
                    user(2L, TENANT_ID, "bob", "bob@example.com")));

            verifiers.verifyExportSucceeds(FILE_NAME, new TenantContext(TENANT_ID));

            assertEquals(csv(row(1L, TENANT_ID, "alice", "alice@example.com"), row(2L, TENANT_ID, "bob", "bob@example.com")),
                    verifiers.verifyUploadAndGetCsv());
        }

        @Test
        void shouldExportUsersEvenWhenSingleRecordIsLargerThanWriteBuffer() {
            stubs.arrangeTemporaryFilesAndUpload();
            String oversizedEmail = "x".repeat(WRITE_BUFFER_SIZE + 1);
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.just(user(1L, TENANT_ID, "alice", oversizedEmail)));

            verifiers.verifyExportSucceeds(FILE_NAME, new TenantContext(TENANT_ID));

            assertEquals(csv(row(1L, TENANT_ID, "alice", oversizedEmail)),
                    verifiers.verifyUploadAndGetCsv());
        }

        // ---------------------------------------------------------------------------------------------
        // tenant context failures and the antipattern behaviours
        // ---------------------------------------------------------------------------------------------

        @ParameterizedTest(name = "tenant {0}")
        @ValueSource(longs = {0L, 1L, 42L, -1L, Long.MAX_VALUE, Long.MIN_VALUE})
        void shouldQueryRepositoryWithTenantIdFromContext(long tenantId) {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.just(user(1L, tenantId, "alice", "alice@example.com")));

            verifiers.verifyExportSucceeds(FILE_NAME, new TenantContext(tenantId));

            verify(userExportRepository).findAllByTenantId(tenantIdCaptor.capture());
            assertEquals(tenantId, tenantIdCaptor.getValue());
            assertEquals(csv(row(1L, tenantId, "alice", "alice@example.com")), verifiers.verifyUploadAndGetCsv());
        }

        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"users.csv", "users_20260101_120000.csv", "my users (final).csv", "no-extension", ".hidden.csv"})
        void shouldUseTargetFileNameForTemporaryFileAndUpload(String targetFileName) {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(user(1L, TENANT_ID, "alice", "alice@example.com")));

            verifiers.verifyExportSucceeds(targetFileName, new TenantContext(TENANT_ID));

            verify(fileSystemHelper).getTemporaryFilePath(temporaryFileNameCaptor.capture());
            assertEquals(targetFileName, temporaryFileNameCaptor.getValue());
            verify(storageService).uploadFile(uploadFileNameCaptor.capture());
            assertEquals(tempDir.resolve(targetFileName), uploadFileNameCaptor.getValue());
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase#csvFieldCases")
        void shouldEscapeUsernameAndEmailAccordingToRfc4180(String description, String username, String email,
                                                            String expectedUsername, String expectedEmail) {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.just(user(1L, 7L, username, email)));

            verifiers.verifyExportSucceeds(FILE_NAME, new TenantContext(TENANT_ID));

            assertEquals(csv(row(1L, 7L, expectedUsername, expectedEmail)), verifiers.verifyUploadAndGetCsv());
        }

        // 1000 is FLUSH_INTERVAL in the service: probe just below, on, just above and a multiple of it
        @ParameterizedTest(name = "{0} users")
        @CsvSource({
                "1,     1",
                "999,   1",
                "1000,  2",
                "1001,  2",
                "2000,  3",
                "2500,  3"
        })
        void shouldWriteEveryRecordInOrderAroundTheFlushInterval(int userCount, int expectedFlushes) throws Exception {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.range(1, userCount).map(i -> user(i, 7L, "user" + i, "user" + i + "@example.com")));

            verifiers.verifyExportSucceeds(FILE_NAME, new TenantContext(TENANT_ID));
            verify(fileSystemHelper, times(expectedFlushes)).flushBuffer(any(FileChannel.class), any(ByteBuffer.class));

            String[] expectedRows = IntStream.rangeClosed(1, userCount)
                    .mapToObj(i -> row(i, 7L, "user" + i, "user" + i + "@example.com"))
                    .toArray(String[]::new);
            assertEquals(csv(expectedRows), verifiers.verifyUploadAndGetCsv());
        }

        @Test
        void shouldFlushWriteBufferWhenRecordsExceedItsCapacity() {
            // 100 records of ~100 KB are ~10 MB in total, well past the 1 MB write buffer, and only
            // 100 records are written so the FLUSH_INTERVAL path is not what empties the buffer here
            String bigEmail = "x".repeat(100_000);
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.range(1, 100).map(i -> user(i, 7L, "user" + i, bigEmail)));

            verifiers.verifyExportSucceeds(FILE_NAME, new TenantContext(TENANT_ID));

            String csv = verifiers.verifyUploadAndGetCsv();
            byte[] uploaded = csv.getBytes(StandardCharsets.UTF_8);
            assertTrue(uploaded.length > WRITE_BUFFER_SIZE, "export should be larger than the write buffer");
            String[] expectedRows = IntStream.rangeClosed(1, 100)
                    .mapToObj(i -> row(i, 7L, "user" + i, bigEmail))
                    .toArray(String[]::new);
            assertEquals(csv(expectedRows), csv);
        }

        @Test
        void shouldTruncateStaleTemporaryFileLeftByPreviousExport() throws IOException {
            Path temporaryFile = tempDir.resolve(FILE_NAME);
            Files.writeString(temporaryFile, "STALE-CONTENT-FROM-A-PREVIOUS-EXPORT".repeat(1000));
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.just(user(1L, 7L, "alice", "alice@example.com")));

            verifiers.verifyExportSucceeds(FILE_NAME, new TenantContext(TENANT_ID));

            assertEquals(csv(row(1L, 7L, "alice", "alice@example.com")), verifiers.verifyUploadAndGetCsv());
        }

        @Test
        void shouldRunExportOnConfiguredScheduler() {
            AtomicReference<String> repositoryThread = new AtomicReference<>();
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenAnswer(invocation -> {
                repositoryThread.set(Thread.currentThread().getName());
                return Flux.just(user(1L, 7L, "alice", "alice@example.com"));
            });

            verifiers.verifyExportSucceeds(FILE_NAME, new TenantContext(TENANT_ID));

            assertEquals(WORKER_THREAD_NAME, repositoryThread.get());
        }

        @Test
        void shouldResolveTenantContextAtSubscriptionTimeAndNotBefore() {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(user(1L, 5L, "alice", "alice@example.com")));

            // no context yet: assembling the Mono must neither fail nor touch any collaborator
            Mono<S3File> export = userExportService.exportUsersAsCsv(FILE_NAME);
            verifyNoInteractions(userExportRepository, fileSystemHelper, storageService);

            StepVerifier.create(export.contextWrite(Context.of(TenantContext.class, new TenantContext(5L))))
                    .expectNext(new S3File(S3_PREFIX + FILE_NAME, S3_FILE_CHECKSUM))
                    .expectComplete()
                    .verify(TIMEOUT);

            verify(userExportRepository).findAllByTenantId(tenantIdCaptor.capture());
            assertEquals(5L, tenantIdCaptor.getValue());
        }
    }

    @Nested
    class FailureExportTests {
        private final Stubs stubs = new Stubs();
        private final Verifiers verifiers = new Verifiers();

        @Test
        void shouldFailWithTenantContextMissingWhenNoContextIsSet() {
            verifiers.verifyExportFailsWith(TenantContextMissingException.class, "Tenant context is missing");

            verifyNoInteractions(userExportRepository, fileSystemHelper, storageService);
        }

        @Test
        void shouldFailWhenTemporaryFilePathCannotBeResolved() {
            when(fileSystemHelper.getTemporaryFilePath(FILE_NAME))
                    .thenReturn(Mono.error(new IOException("cannot create temp directory")));

            verifiers.verifyExportFailsWith(IOException.class, "cannot create temp directory", new TenantContext(TENANT_ID));

            verifyNoInteractions(userExportRepository, storageService);
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase#unopenableTemporaryFiles")
        void shouldFailBeforeQueryingRepositoryWhenTemporaryFileCannotBeOpened(String description,
                                                                               Function<Path, Path> unopenablePath) {
            doReturn(Mono.just(unopenablePath.apply(tempDir))).when(fileSystemHelper).getTemporaryFilePath(anyString());

            verifiers.verifyExportFailsWith(IOException.class, new TenantContext(TENANT_ID));

            verifyNoInteractions(userExportRepository, storageService);
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase#usersWithMissingTimestamp")
        void shouldFailAndSkipUploadWhenUserTimestampIsMissing(String description, User userWithoutTimestamp) {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(userWithoutTimestamp));

            verifiers.verifyExportFailsWith(NullPointerException.class, new TenantContext(TENANT_ID));

            verifyNoInteractions(storageService);
        }

        @Test
        void shouldFailAndSkipUploadWhenGeneratedFileCannotBeRead() {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(user(1L, TENANT_ID, "alice", "alice@example.com")));
            when(storageService.uploadFile(any(Path.class))).thenReturn(Mono.error(new IOException("read failed")));

            verifiers.verifyExportFailsWith(IOException.class, "read failed", new TenantContext(TENANT_ID));
        }

        @Test
        void shouldFailWhenUploadFails() {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(storageService.uploadFile(any(Path.class)))
                    .thenReturn(Mono.error(new IllegalStateException("S3 unavailable")));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(user(1L, TENANT_ID, "alice", "alice@example.com")));

            verifiers.verifyExportFailsWith(IllegalStateException.class, "S3 unavailable", new TenantContext(TENANT_ID));

            verify(storageService).uploadFile(uploadFileNameCaptor.capture());
            assertEquals(tempDir.resolve(FILE_NAME), uploadFileNameCaptor.getValue());
        }

        @Test
        void shouldCompleteEmptyWhenUploadEmitsNothing() {
            doReturn(Mono.just(tempDir.resolve(FILE_NAME))).when(fileSystemHelper).getTemporaryFilePath(anyString());
            when(storageService.uploadFile(any(Path.class))).thenReturn(Mono.empty());
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(user(1L, TENANT_ID, "alice", "alice@example.com")));

            verifiers.verifyExportFailsWith(IllegalStateException.class, "Upload returned empty", new TenantContext(TENANT_ID));

            verify(storageService).uploadFile(any(Path.class));
        }

        @Test
        void shouldFailWhenTenantHasNoUsers() {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());

            verifiers.verifyExportFailsWith(EntityNotFoundException.class, new TenantContext(TENANT_ID));

            verifyNoInteractions(storageService);
        }
    }
}
