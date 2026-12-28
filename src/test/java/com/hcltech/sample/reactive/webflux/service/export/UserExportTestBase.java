package com.hcltech.sample.reactive.webflux.service.export;

import com.hcltech.sample.reactive.webflux.ctx.TenantContext;
import com.hcltech.sample.reactive.webflux.dto.S3File;
import com.hcltech.sample.reactive.webflux.helper.FileSystemHelper;
import com.hcltech.sample.reactive.webflux.model.User;
import com.hcltech.sample.reactive.webflux.repository.UserExportRepository;
import com.hcltech.sample.reactive.webflux.service.S3DummyStorageService;
import com.hcltech.sample.reactive.webflux.service.UserExportService;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.provider.Arguments;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.Spy;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase.Constants.*;
import static com.hcltech.sample.reactive.webflux.service.export.UserExportTestBase.Fixtures.user;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

public class UserExportTestBase {
    // @TempDir must not be private
    @TempDir
    protected Path tempDir;

    @Mock
    protected UserExportRepository userExportRepository;

    @Mock
    protected S3DummyStorageService storageService;

    @Spy
    protected FileSystemHelper fileSystemHelper;

    @Captor
    protected ArgumentCaptor<Path> uploadFileNameCaptor;

    @Captor
    protected ArgumentCaptor<Long> tenantIdCaptor;

    @Captor
    protected ArgumentCaptor<String> temporaryFileNameCaptor;

    protected Scheduler scheduler;

    protected UserExportService userExportService;

    protected static Stream<Arguments> csvFieldCases() {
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

    protected static Stream<Arguments> unopenableTemporaryFiles() {
        return Stream.of(
                Arguments.of("parent directory does not exist",
                        (Function<Path, Path>) dir -> dir.resolve("missing-directory").resolve("users.csv")),
                Arguments.of("path is a directory",
                        (Function<Path, Path>) dir -> dir));
    }

    protected static Stream<Arguments> failingRepositoryResults() {
        IllegalStateException failure = new IllegalStateException("database unavailable");
        return Stream.of(
                Arguments.of("fails before emitting any user", Flux.<User>error(failure)),
                Arguments.of("fails after emitting a user", Flux.concat(
                        Flux.just(user(1L, 7L, "alice", "alice@example.com")), Flux.<User>error(failure))));
    }

    protected static Stream<Arguments> usersWithMissingTimestamp() {
        return Stream.of(
                Arguments.of("createdAt is null", user(1L, 7L, "alice", "alice@example.com", null, UPDATED_AT)),
                Arguments.of("updatedAt is null", user(1L, 7L, "alice", "alice@example.com", CREATED_AT, null)),
                Arguments.of("both timestamps are null", user(1L, 7L, "alice", "alice@example.com", null, null)));
    }

    @BeforeEach
    void setup() {
        // Executors.newSingleThreadExecutor() creates its thread lazily on the first submitted task
        // (Schedulers.newSingle() would start it up front, before the test could set a context).
        ExecutorService workerExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, WORKER_THREAD_NAME);
            thread.setDaemon(true);
            return thread;
        });
        scheduler = Schedulers.fromExecutorService(workerExecutor);
    }

    @AfterEach
    void tearDown() {
        scheduler.dispose();
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public final class Constants {
        public static final Duration TIMEOUT = Duration.ofSeconds(10);
        public static final String WORKER_THREAD_NAME = "user-export-test-worker";
        public static final String FILE_NAME = "users.csv";
        public static final String S3_PREFIX = "s3://dummy-bucket/";
        public static final String S3_FILE_CHECKSUM = "dummy-checksum";
        public static final String HEADER = "id,tenantId,username,email,createdAt,updatedAt";
        public static final String CRLF = StringUtils.CR + StringUtils.LF;
        // mirrors the private BUFFER_SIZE of UserExportServiceImpl
        public static final int WRITE_BUFFER_SIZE = 1024 * 1024;

        public static final long TENANT_ID = 7L;
        public static final String CREATED = "2024-01-01T00:00:00Z";
        public static final String UPDATED = "2024-06-15T10:15:30.123456Z";
        public static final Instant CREATED_AT = Instant.parse(CREATED);
        public static final Instant UPDATED_AT = Instant.parse(UPDATED);
    }

    @NoArgsConstructor
    protected final class Stubs {
        public void arrangeTemporaryFilesAndUpload() {
            doAnswer(invocation -> Mono.just(tempDir.resolve(invocation.<String>getArgument(0))))
                    .when(fileSystemHelper).getTemporaryFilePath(anyString());
            when(storageService.uploadFile(any(Path.class))).thenAnswer(invocation ->
                    Mono.just(new S3File(S3_PREFIX + invocation.<Path>getArgument(0).getFileName(), S3_FILE_CHECKSUM)));
        }
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public final class Fixtures {
        public static User user(long id, long tenantId, String username, String email) {
            return user(id, tenantId, username, email, CREATED_AT, UPDATED_AT);
        }

        public static User user(long id, long tenantId, String username, String email,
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
        public static String row(long id, long tenantId, String username, String email) {
            return String.join(",", String.valueOf(id), String.valueOf(tenantId), username, email, CREATED, UPDATED);
        }

        /**
         * The expected CSV: header plus the given records, each terminated by the platform line separator.
         */
        public static String csv(String... records) {
            StringBuilder csv = new StringBuilder(HEADER).append(CRLF);
            for (String record : records) {
                csv.append(record).append(CRLF);
            }
            return csv.toString();
        }
    }

    @NoArgsConstructor
    protected final class Verifiers {
        public void verifyExportSucceeds(String targetFileName) {
            verifyExportSucceeds(targetFileName, null);
        }

        public void verifyExportSucceeds(String targetFileName, TenantContext tenantContext) {
            Mono<S3File> exportMono = getExportMono(targetFileName, tenantContext);

            StepVerifier.create(exportMono)
                    .expectNext(new S3File(S3_PREFIX + targetFileName, S3_FILE_CHECKSUM))
                    .expectComplete()
                    .verify(TIMEOUT);
        }

        public String verifyUploadAndGetCsv() {
            try {
                verify(storageService).uploadFile(uploadFileNameCaptor.capture());
                byte[] bytes = Files.readAllBytes(uploadFileNameCaptor.getValue()); // verify file exists and is readable
                return new String(bytes, StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new RuntimeException("failed to read uploaded file", e);
            }
        }

        public void verifyExportFailsWith(Class<? extends Throwable> expectedType) {
            verifyExportFailsWith(expectedType, (TenantContext) null);
        }

        public void verifyExportFailsWith(Class<? extends Throwable> expectedType, TenantContext tenantContext) {
            Mono<S3File> exportMono = getExportMono(FILE_NAME, tenantContext);

            StepVerifier.create(exportMono)
                    .expectErrorSatisfies(error -> assertInstanceOf(expectedType, error))
                    .verify(TIMEOUT);
        }

        public void verifyExportFailsWith(Class<? extends Throwable> expectedType, String expectedMessage) {
            verifyExportFailsWith(expectedType, expectedMessage, null);
        }

        public void verifyExportFailsWith(Class<? extends Throwable> expectedType, String expectedMessage, TenantContext tenantContext) {
            Mono<S3File> exportMono = getExportMono(FILE_NAME, tenantContext);

            StepVerifier.create(exportMono)
                    .expectErrorSatisfies(error -> {
                        assertInstanceOf(expectedType, error);
                        assertEquals(expectedMessage, error.getMessage());
                    })
                    .verify(TIMEOUT);
        }

        private Mono<S3File> getExportMono(String fileName, TenantContext tenantContext) {
            if (tenantContext != null) {
                return userExportService.exportUsersAsCsv(fileName).contextWrite(Context.of(TenantContext.class, tenantContext));
            } else {
                return userExportService.exportUsersAsCsv(fileName);
            }
        }
    }
}
