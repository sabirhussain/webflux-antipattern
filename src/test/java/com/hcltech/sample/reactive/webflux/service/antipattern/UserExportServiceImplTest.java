package com.hcltech.sample.reactive.webflux.service.antipattern;

import com.hcltech.sample.reactive.webflux.ctx.TenantContext;
import com.hcltech.sample.reactive.webflux.ctx.TenantContextHolder;
import com.hcltech.sample.reactive.webflux.dto.S3File;
import com.hcltech.sample.reactive.webflux.exception.TenantContextMissingException;
import com.hcltech.sample.reactive.webflux.helper.FileSystemHelper;
import com.hcltech.sample.reactive.webflux.helper.UserExportHelper;
import com.hcltech.sample.reactive.webflux.model.User;
import com.hcltech.sample.reactive.webflux.repository.UserExportRepository;
import com.hcltech.sample.reactive.webflux.service.S3DummyStorageService;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.test.publisher.PublisherProbe;

import java.io.IOException;
import java.nio.BufferOverflowException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.hcltech.sample.reactive.webflux.service.antipattern.UserExportServiceImplTest.Constants.*;
import static com.hcltech.sample.reactive.webflux.service.antipattern.UserExportServiceImplTest.Fixtures.*;
import static org.junit.jupiter.api.Assertions.*;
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
class UserExportServiceImplTest {
    // @TempDir must not be private
    @TempDir
    Path tempDir;
    @Mock
    private UserExportRepository userExportRepository;
    @Mock
    private S3DummyStorageService storageService;
    @Spy
    private FileSystemHelper fileSystemHelper;
    @Captor
    private ArgumentCaptor<Long> tenantIdCaptor;
    @Captor
    private ArgumentCaptor<String> temporaryFileNameCaptor;
    @Captor
    private ArgumentCaptor<Path> readPathCaptor;
    @Captor
    private ArgumentCaptor<String> uploadFileNameCaptor;
    @Captor
    private ArgumentCaptor<byte[]> uploadContentCaptor;
    private Scheduler scheduler;
    private UserExportServiceImpl userExportService;

    @BeforeEach
    void setUp() {
        // JUnit reuses its pooled worker threads across tests, and a worker created while another
        // test held an inheritable context carries that value around forever; start clean so the
        // scheduler thread created below inherits exactly what this test sets.
        TenantContextHolder.removeContext();

        // Executors.newSingleThreadExecutor() creates its thread lazily on the first submitted task
        // (Schedulers.newSingle() would start it up front, before the test could set a context).
        ExecutorService workerExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, WORKER_THREAD_NAME);
            thread.setDaemon(true);
            return thread;
        });
        scheduler = Schedulers.fromExecutorService(workerExecutor);
        UserExportHelper exportHelper = spy(UserExportHelper.class);
        userExportService = new UserExportServiceImpl(userExportRepository, storageService, fileSystemHelper, exportHelper, scheduler);
    }

    @AfterEach
    void tearDown() {
        TenantContextHolder.removeContext();
        scheduler.dispose();
    }

    @Nested
    class SuccessfulExportTests {
        private Stubs stubs = new Stubs();
        private Verifiers verifiers = new Verifiers();

        static Stream<Arguments> csvFieldCases() {
            return Stream.of(
                    Arguments.of("plain values are written as is",
                            "alice", "alice@example.com", "alice", "alice@example.com"),
                    Arguments.of("a comma in the username wraps it in quotes",
                            "smith, john", "john@example.com", "\"smith, john\"", "john@example.com"),
                    Arguments.of("a comma in the email wraps it in quotes",
                            "alice", "a@example.com, b@example.com", "alice", "\"a@example.com, b@example.com\""),
                    Arguments.of("embedded double quotes are doubled",
                            "he said \"hi\"", "alice@example.com", "\"he said \"\"hi\"\"\"", "alice@example.com"),
                    Arguments.of("a line feed wraps the field in quotes",
                            "alice", "line1\nline2", "alice", "\"line1\nline2\""),
                    Arguments.of("a carriage return wraps the field in quotes",
                            "line1\rline2", "alice@example.com", "\"line1\rline2\"", "alice@example.com"),
                    Arguments.of("a CRLF wraps the field in quotes",
                            "alice", "line1\r\nline2", "alice", "\"line1\r\nline2\""),
                    Arguments.of("every special character together",
                            "a,\"b\"\r\nc", "alice@example.com", "\"a,\"\"b\"\"\r\nc\"", "alice@example.com"),
                    Arguments.of("a lone double quote",
                            "\"", "alice@example.com", "\"\"\"\"", "alice@example.com"),
                    Arguments.of("a lone comma",
                            ",", "alice@example.com", "\",\"", "alice@example.com"),
                    Arguments.of("an already quoted value is quoted again",
                            "\"quoted\"", "alice@example.com", "\"\"\"quoted\"\"\"", "alice@example.com"),
                    Arguments.of("null values become empty fields",
                            null, null, "", ""),
                    Arguments.of("empty values stay empty fields",
                            "", "", "", ""),
                    Arguments.of("surrounding spaces are preserved without quotes",
                            "  padded  ", "  alice@example.com ", "  padded  ", "  alice@example.com "),
                    Arguments.of("semicolon, tab and apostrophe are not special",
                            "o'brien;x\ty", "alice@example.com", "o'brien;x\ty", "alice@example.com"),
                    // "Zoë 日本語 😀" - multi-byte characters must survive the UTF-8 round trip untouched
                    Arguments.of("non-ASCII characters survive the UTF-8 round trip",
                            "Zoë 日本語 😀", "alice@example.com",
                            "Zoë 日本語 😀", "alice@example.com"));
        }

        @Test
        void shouldExportTenantUsersAsCsvAndReturnUploadedLocation() {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(
                    user(1L, 7L, "alice", "alice@example.com"),
                    user(2L, 7L, "bob", "bob@example.com")));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            verify(userExportRepository).findAllByTenantId(tenantIdCaptor.capture());
            assertEquals(TENANT_ID, tenantIdCaptor.getValue());

            verify(fileSystemHelper).getTemporaryFilePath(temporaryFileNameCaptor.capture());
            assertEquals(FILE_NAME, temporaryFileNameCaptor.getValue());

            verify(fileSystemHelper).readFileBytes(readPathCaptor.capture());
            assertEquals(tempDir.resolve(FILE_NAME), readPathCaptor.getValue());

            assertEquals(csv(row(1L, 7L, "alice", "alice@example.com"), row(2L, 7L, "bob", "bob@example.com")),
                    verifyUploadAndGetCsv());
            assertEquals(FILE_NAME, uploadFileNameCaptor.getValue());
        }

        @Test
        void shouldWriteOnlyHeaderWhenTenantHasNoUsers() {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            assertEquals(csv(), verifyUploadAndGetCsv());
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
            assertEquals(csv(row(1L, tenantId, "alice", "alice@example.com")), verifyUploadAndGetCsv());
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
            verify(fileSystemHelper).readFileBytes(readPathCaptor.capture());
            assertEquals(tempDir.resolve(targetFileName), readPathCaptor.getValue());
            verify(storageService).uploadFile(uploadFileNameCaptor.capture(), any(byte[].class));
            assertEquals(targetFileName, uploadFileNameCaptor.getValue());
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("csvFieldCases")
        void shouldEscapeUsernameAndEmailAccordingToRfc4180(String description, String username, String email,
                                                            String expectedUsername, String expectedEmail) {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.just(user(1L, 7L, username, email)));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            assertEquals(csv(row(1L, 7L, expectedUsername, expectedEmail)), verifyUploadAndGetCsv());
        }

        // 1000 is FLUSH_INTERVAL in the service: probe just below, on, just above and a multiple of it
        @ParameterizedTest(name = "{0} users")
        @ValueSource(ints = {0, 1, 999, 1000, 1001, 2000, 2500})
        void shouldWriteEveryRecordInOrderAroundTheFlushInterval(int userCount) {
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.range(1, userCount).map(i -> user(i, 7L, "user" + i, "user" + i + "@example.com")));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            String[] expectedRows = IntStream.rangeClosed(1, userCount)
                    .mapToObj(i -> row(i, 7L, "user" + i, "user" + i + "@example.com"))
                    .toArray(String[]::new);
            assertEquals(csv(expectedRows), verifyUploadAndGetCsv());
        }

        // ---------------------------------------------------------------------------------------------
        // failures in the collaborators and in the file handling
        // ---------------------------------------------------------------------------------------------

        @Test
        void shouldFlushWriteBufferWhenRecordsExceedItsCapacity() {
            // 100 records of ~100 KB are ~10 MB in total, well past the 8 MB write buffer, and only
            // 100 records are written so the FLUSH_INTERVAL path is not what empties the buffer here
            String bigEmail = "x".repeat(100_000);
            stubs.arrangeTemporaryFilesAndUpload();
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.range(1, 100).map(i -> user(i, 7L, "user" + i, bigEmail)));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportSucceeds(FILE_NAME);

            verify(storageService).uploadFile(anyString(), uploadContentCaptor.capture());
            byte[] uploaded = uploadContentCaptor.getValue();
            assertTrue(uploaded.length > WRITE_BUFFER_SIZE, "export should be larger than the write buffer");
            String[] expectedRows = IntStream.rangeClosed(1, 100)
                    .mapToObj(i -> row(i, 7L, "user" + i, bigEmail))
                    .toArray(String[]::new);
            assertArrayEquals(csv(expectedRows).getBytes(StandardCharsets.UTF_8), uploaded);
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

            assertEquals(csv(row(1L, 7L, "alice", "alice@example.com")), verifyUploadAndGetCsv());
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

        private String verifyUploadAndGetCsv() {
            verify(storageService).uploadFile(uploadFileNameCaptor.capture(), uploadContentCaptor.capture());
            return new String(uploadContentCaptor.getValue(), StandardCharsets.UTF_8);
        }
    }

    @Nested
    class FailureExportTests {
        private Stubs stubs = new Stubs();
        private Verifiers verifiers = new Verifiers();

        static Stream<Arguments> unopenableTemporaryFiles() {
            return Stream.of(
                    Arguments.of("parent directory does not exist",
                            (Function<Path, Path>) dir -> dir.resolve("missing-directory").resolve("users.csv")),
                    Arguments.of("path is a directory",
                            (Function<Path, Path>) dir -> dir));
        }

        static Stream<Arguments> failingRepositoryResults() {
            IllegalStateException failure = new IllegalStateException("database unavailable");
            return Stream.of(
                    Arguments.of("fails before emitting any user", Flux.<User>error(failure)),
                    Arguments.of("fails after emitting a user", Flux.concat(
                            Flux.just(user(1L, 7L, "alice", "alice@example.com")), Flux.<User>error(failure))));
        }

        static Stream<Arguments> usersWithMissingTimestamp() {
            return Stream.of(
                    Arguments.of("createdAt is null", user(1L, 7L, "alice", "alice@example.com", null, UPDATED_AT)),
                    Arguments.of("updatedAt is null", user(1L, 7L, "alice", "alice@example.com", CREATED_AT, null)),
                    Arguments.of("both timestamps are null", user(1L, 7L, "alice", "alice@example.com", null, null)));
        }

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
            verify(fileSystemHelper, never()).readFileBytes(any(Path.class));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("unopenableTemporaryFiles")
        void shouldFailBeforeQueryingRepositoryWhenTemporaryFileCannotBeOpened(String description,
                                                                               Function<Path, Path> unopenablePath) {
            doReturn(Mono.just(unopenablePath.apply(tempDir))).when(fileSystemHelper).getTemporaryFilePath(anyString());
            PublisherProbe<byte[]> readProbe = stubs.arrangeFileReadTracker();
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            StepVerifier.create(userExportService.exportUsersAsCsv(FILE_NAME))
                    .expectErrorSatisfies(error -> assertInstanceOf(IOException.class, error))
                    .verify(TIMEOUT);

            verifyNoInteractions(userExportRepository, storageService);
            readProbe.assertWasNotSubscribed();
        }

        @ParameterizedTest(name = "repository {0}")
        @MethodSource("failingRepositoryResults")
        void shouldFailAndSkipReadAndUploadWhenRepositoryFails(String description, Flux<User> repositoryResult) {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            PublisherProbe<byte[]> readProbe = stubs.arrangeFileReadTracker();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(repositoryResult);
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(IllegalStateException.class, "database unavailable");

            readProbe.assertWasNotSubscribed();
            verifyNoInteractions(storageService);
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("usersWithMissingTimestamp")
        void shouldFailAndSkipUploadWhenUserTimestampIsMissing(String description, User userWithoutTimestamp) {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            PublisherProbe<byte[]> readProbe = stubs.arrangeFileReadTracker();
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.just(userWithoutTimestamp));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(NullPointerException.class);

            readProbe.assertWasNotSubscribed();
            verifyNoInteractions(storageService);
        }

        @Test
        void shouldFailWhenSingleRecordIsLargerThanWriteBuffer() {
            // Documents a current limitation: a record is written into the fixed 8 MB buffer in one
            // piece, so a single record that cannot fit even in an empty buffer fails the whole export.
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            PublisherProbe<byte[]> readProbe = stubs.arrangeFileReadTracker();
            String oversizedEmail = "x".repeat(WRITE_BUFFER_SIZE + 1);
            when(userExportRepository.findAllByTenantId(anyLong()))
                    .thenReturn(Flux.just(user(1L, 7L, "alice", oversizedEmail)));
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(BufferOverflowException.class);

            readProbe.assertWasNotSubscribed();
            verifyNoInteractions(storageService);
        }

        @Test
        void shouldFailAndSkipUploadWhenGeneratedFileCannotBeRead() {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            doReturn(Mono.error(new IOException("read failed"))).when(fileSystemHelper).readFileBytes(any(Path.class));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(IOException.class, "read failed");

            verifyNoInteractions(storageService);
        }

        @Test
        void shouldFailWhenUploadFails() {
            when(fileSystemHelper.getTemporaryFilePath(anyString())).thenReturn(Mono.just(tempDir.resolve(FILE_NAME)));
            when(storageService.uploadFile(anyString(), any(byte[].class)))
                    .thenReturn(Mono.error(new IllegalStateException("S3 unavailable")));
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            verifiers.verifyExportFailsWith(IllegalStateException.class, "S3 unavailable");

            verify(storageService).uploadFile(uploadFileNameCaptor.capture(), uploadContentCaptor.capture());
            assertEquals(FILE_NAME, uploadFileNameCaptor.getValue());
            assertEquals(csv(), new String(uploadContentCaptor.getValue(), StandardCharsets.UTF_8));
        }

        @Test
        void shouldCompleteEmptyWhenUploadEmitsNothing() {
            doReturn(Mono.just(tempDir.resolve(FILE_NAME))).when(fileSystemHelper).getTemporaryFilePath(anyString());
            when(storageService.uploadFile(anyString(), any(byte[].class))).thenReturn(Mono.empty());
            when(userExportRepository.findAllByTenantId(anyLong())).thenReturn(Flux.empty());
            TenantContextHolder.setContext(new TenantContext(TENANT_ID), true);

            StepVerifier.create(userExportService.exportUsersAsCsv(FILE_NAME))
                    .expectErrorSatisfies(error -> {
                        assertInstanceOf(IllegalStateException.class, error);
                        assertEquals("Upload returned empty", error.getMessage());
                    })
                    .verify(TIMEOUT);

            verify(storageService).uploadFile(anyString(), any(byte[].class));
        }
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    final class Constants {
        static final Duration TIMEOUT = Duration.ofSeconds(10);
        static final String WORKER_THREAD_NAME = "user-export-test-worker";
        static final String FILE_NAME = "users.csv";
        static final String S3_PREFIX = "s3://dummy-bucket/";
        static final String S3_FILE_CHECKSUM = "dummy-checksum";
        static final String HEADER = "id,tenantId,username,email,createdAt,updatedAt";
        static final String LS = System.lineSeparator();
        // mirrors the private BUFFER_SIZE of UserExportServiceImpl
        static final int WRITE_BUFFER_SIZE = 8 * 1024 * 1024;

        static final long TENANT_ID = 7L;
        static final String CREATED = "2024-01-01T00:00:00Z";
        static final String UPDATED = "2024-06-15T10:15:30.123456Z";
        static final Instant CREATED_AT = Instant.parse(CREATED);
        static final Instant UPDATED_AT = Instant.parse(UPDATED);
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    final class Stubs {
        void arrangeTemporaryFilesAndUpload() {
            doAnswer(invocation -> Mono.just(tempDir.resolve(invocation.<String>getArgument(0))))
                    .when(fileSystemHelper).getTemporaryFilePath(anyString());
            when(storageService.uploadFile(anyString(), any(byte[].class))).thenAnswer(invocation ->
                    Mono.just(new S3File(S3_PREFIX + invocation.<String>getArgument(0), S3_FILE_CHECKSUM)));
        }

        /**
         * readFileBytes() is called while the pipeline is assembled, even when writing the file later
         * fails, so "never read" can only be asserted by checking the returned Mono was never subscribed.
         */
        PublisherProbe<byte[]> arrangeFileReadTracker() {
            PublisherProbe<byte[]> readProbe = PublisherProbe.of(Mono.just(new byte[0]));
            doReturn(readProbe.mono()).when(fileSystemHelper).readFileBytes(any(Path.class));
            return readProbe;
        }
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    final class Fixtures {
        static User user(long id, long tenantId, String username, String email) {
            return user(id, tenantId, username, email, CREATED_AT, UPDATED_AT);
        }

        static User user(long id, long tenantId, String username, String email,
                         Instant createdAt, Instant updatedAt) {
            User user = new User();
            user.setId(id);
            user.setTenantId(tenantId);
            user.setUsername(username);
            user.setEmail(email);
            user.setCreatedAt(createdAt);
            user.setUpdatedAt(updatedAt);
            return user;
        }

        /**
         * One expected CSV record for users built with the default timestamps; fields are written verbatim.
         */
        static String row(long id, long tenantId, String username, String email) {
            return String.join(",", String.valueOf(id), String.valueOf(tenantId), username, email, CREATED, UPDATED);
        }

        /**
         * The expected CSV: header plus the given records, each terminated by the platform line separator.
         */
        static String csv(String... records) {
            StringBuilder csv = new StringBuilder(HEADER).append(LS);
            for (String record : records) {
                csv.append(record).append(LS);
            }
            return csv.toString();
        }
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    final class Verifiers {
        void verifyExportSucceeds(String targetFileName) {
            StepVerifier.create(userExportService.exportUsersAsCsv(targetFileName))
                    .expectNext(new S3File(S3_PREFIX + targetFileName, S3_FILE_CHECKSUM))
                    .expectComplete()
                    .verify(TIMEOUT);
        }

        void verifyExportFailsWith(Class<? extends Throwable> expectedType) {
            StepVerifier.create(userExportService.exportUsersAsCsv(FILE_NAME))
                    .expectErrorSatisfies(error -> assertInstanceOf(expectedType, error))
                    .verify(TIMEOUT);
        }

        void verifyExportFailsWith(Class<? extends Throwable> expectedType, String expectedMessage) {
            StepVerifier.create(userExportService.exportUsersAsCsv(FILE_NAME))
                    .expectErrorSatisfies(error -> {
                        assertInstanceOf(expectedType, error);
                        assertEquals(expectedMessage, error.getMessage());
                    })
                    .verify(TIMEOUT);
        }
    }
}
