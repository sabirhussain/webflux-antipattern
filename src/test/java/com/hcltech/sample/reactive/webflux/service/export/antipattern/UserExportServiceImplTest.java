package com.hcltech.sample.reactive.webflux.service.export.antipattern;

import com.hcltech.sample.reactive.webflux.ctx.TenantContext;
import com.hcltech.sample.reactive.webflux.ctx.TenantContextHolder;
import com.hcltech.sample.reactive.webflux.dto.S3File;
import com.hcltech.sample.reactive.webflux.exception.TenantContextMissingException;
import com.hcltech.sample.reactive.webflux.helper.UserExportHelper;
import com.hcltech.sample.reactive.webflux.model.User;
import com.hcltech.sample.reactive.webflux.service.antipattern.UserExportServiceImpl;
import com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase;
import org.junit.jupiter.api.AfterEach;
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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase.Constants.*;
import static com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase.Fixtures.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/*
 * Unit test for the antipattern CSV export. The three collaborators (repository, file system helper
 * and S3 storage) are mocked, but the CSV itself is really written to a JUnit @TempDir by the
 * service's own FileChannel code, then read back and handed to the (mocked) storage - so what the
 * ArgumentCaptors see on uploadFile() is the exact CSV the service produced.
 *
 * The service subscribes on a pooled scheduler and reads the ThreadLocal tenant context on that
 * worker thread, so the tests drive it with the same kind of lazily-started single-thread scheduler
 * UserServiceImplTest uses: the worker is only born on first subscription and inherits whatever
 * context the test has set at that moment, which makes both the happy path and the
 * antipattern behaviours (context invisible across the hop, stale tenant on a reused worker)
 * deterministic.
 */
@ExtendWith(MockitoExtension.class)
class UserExportServiceImplTest extends UserExportTestBase {

    @BeforeEach
    void setUp() {
        // JUnit reuses its pooled worker threads across tests, and a worker created while another
        // test held an inheritable context carries that value around forever; start clean so the
        // scheduler thread created below inherits exactly what this test sets.
        TenantContextHolder.removeContext();

        UserExportHelper exportHelper = spy(UserExportHelper.class);
        userExportService = new UserExportServiceImpl(userExportRepository, storageService, fileSystemHelper, exportHelper, scheduler);
    }

    @AfterEach
    void tearDown() {
        TenantContextHolder.removeContext();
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
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            assertEquals(csv(row(1L, TENANT_ID, "alice", "alice@example.com"), row(2L, TENANT_ID, "bob", "bob@example.com")),
                    verifiers.verifyUploadAndGetCsv());
        }

        @Test
        void shouldExportUsersEvenWhenSingleRecordIsLargerThanWriteBuffer() {
            stubs.arrangeTemporaryFilesAndUpload();
            String oversizedEmail = "x".repeat(WRITE_BUFFER_SIZE + 1);
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.just(user(1L, 7L, "alice", oversizedEmail)));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            assertEquals(csv(row(1L, 7L, "alice", oversizedEmail)),
                    verifiers.verifyUploadAndGetCsv());
        }

        @Test
        void shouldWriteOnlyHeaderWhenTenantHasNoUsers() {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            assertEquals(csv(), verifiers.verifyUploadAndGetCsv());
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
            TenantContextHolder.setContext(new TenantContext(tenantId), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            verify(userExportRepository).findAllByTenantId(tenantIdCaptor.capture());
            assertEquals(tenantId, tenantIdCaptor.getValue());
            assertEquals(csv(row(1L, tenantId, "alice", "alice@example.com")), verifiers.verifyUploadAndGetCsv());
        }

        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"users.csv", "users_20260101_120000.csv", "my users (final).csv", "no-extension", ".hidden.csv"})
        void shouldUseTargetFileNameForTemporaryFileAndUpload(String targetFileName) {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(targetFileName);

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
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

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
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);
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
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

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
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            assertEquals(csv(row(1L, 7L, "alice", "alice@example.com")), verifiers.verifyUploadAndGetCsv());
        }

        @Test
        void shouldRunWholeExportOnUserExportServiceScheduler() {
            AtomicReference<String> repositoryThread = new AtomicReference<>();
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenAnswer(invocation -> {
                repositoryThread.set(Thread.currentThread().getName());
                return Flux.empty();
            });
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            assertEquals(WORKER_THREAD_NAME, repositoryThread.get());
        }

        @Test
        void shouldResolveTenantContextAtSubscriptionTimeAndNotBefore() {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());

            // no context yet: assembling the Mono must neither fail nor touch any collaborator
            Mono<S3File> export = userExportService.exportUsersAsCsv(FILE_NAME);
            verifyNoInteractions(userExportRepository, fileSystemHelper, storageService);

            TenantContextHolder.setContext(new TenantContext(5L), true);
            StepVerifier.create(export)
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
        void shouldFailWithTenantContextMissingWhenContextIsOnlySetOnCallingThread() {
            // Demonstrates the antipattern: subscribeOn() moves execution to a pooled thread before the
            // ThreadLocal is read, so a regular (non-inheritable) context set on the calling thread
            // never reaches the service and is reported as missing.
            TenantContextHolder.setContext(new TenantContext(42L));

            verifiers.verifyExportFailsWith(TenantContextMissingException.class, "Tenant context is missing");

            verifyNoInteractions(userExportRepository, fileSystemHelper, storageService);
        }

        @Test
        void shouldReuseStaleTenantIdWhenPooledWorkerThreadIsReusedAcrossExports() {
            // InheritableThreadLocal is copied onto a worker only once, when that thread is created. The
            // worker created for tenant 1 keeps seeing tenant 1 even after the request thread moves on
            // to tenant 2, because the pool reuses it - the second tenant's export reads the first
            // tenant's users.
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());

            TenantContextHolder.setContext(new TenantContext(1L), true);
            verifiers.verifyExportSucceeds(FILE_NAME);
            TenantContextHolder.removeContext();

            TenantContextHolder.setContext(new TenantContext(2L), true);
            verifiers.verifyExportSucceeds(FILE_NAME);

            verify(userExportRepository, times(2)).findAllByTenantId(tenantIdCaptor.capture());
            assertEquals(List.of(1L, 1L), tenantIdCaptor.getAllValues());
            verify(userExportRepository, never()).findAllByTenantId(2L);
        }

        @Test
        void shouldFailWhenTemporaryFilePathCannotBeResolved() {
            when(fileSystemHelper.getTemporaryFilePath(FILE_NAME))
                    .thenReturn(Mono.error(new IOException("cannot create temp directory")));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(IOException.class, "cannot create temp directory");

            verifyNoInteractions(userExportRepository, storageService);
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase#unopenableTemporaryFiles")
        void shouldFailBeforeQueryingRepositoryWhenTemporaryFileCannotBeOpened(String description,
                                                                               Function<Path, Path> unopenablePath) {
            doReturn(Mono.just(unopenablePath.apply(tempDir))).when(fileSystemHelper).getTemporaryFilePath(anyString());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(IOException.class);

            verifyNoInteractions(userExportRepository, storageService);
        }

        @ParameterizedTest(name = "repository {0}")
        @MethodSource("com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase#failingRepositoryResults")
        void shouldFailAndSkipReadAndUploadWhenRepositoryFails(String description, Flux<User> repositoryResult) {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(repositoryResult);
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(IllegalStateException.class, "database unavailable");

            verifyNoInteractions(storageService);
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase#usersWithMissingTimestamp")
        void shouldFailAndSkipUploadWhenUserTimestampIsMissing(String description, User userWithoutTimestamp) {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(userWithoutTimestamp));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(NullPointerException.class);

            verifyNoInteractions(storageService);
        }

        @Test
        void shouldFailAndSkipUploadWhenGeneratedFileCannotBeRead() {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            when(storageService.uploadFile(any(Path.class))).thenReturn(Mono.error(new IOException("read failed")));

            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);
            verifiers.verifyExportFailsWith(IOException.class, "read failed");
        }

        @Test
        void shouldFailWhenUploadFails() {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(storageService.uploadFile(any(Path.class)))
                    .thenReturn(Mono.error(new IllegalStateException("S3 unavailable")));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(IllegalStateException.class, "S3 unavailable");

            verify(storageService).uploadFile(uploadFileNameCaptor.capture());
            assertEquals(tempDir.resolve(FILE_NAME), uploadFileNameCaptor.getValue());
        }

        @Test
        void shouldCompleteEmptyWhenUploadEmitsNothing() {
            doReturn(Mono.just(tempDir.resolve(FILE_NAME))).when(fileSystemHelper).getTemporaryFilePath(anyString());
            when(storageService.uploadFile(any(Path.class))).thenReturn(Mono.empty());
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(IllegalStateException.class, "Upload returned empty");

            verify(storageService).uploadFile(any(Path.class));
        }
    }
}
