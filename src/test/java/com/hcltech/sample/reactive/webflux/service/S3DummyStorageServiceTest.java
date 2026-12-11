package com.hcltech.sample.reactive.webflux.service;

import com.hcltech.sample.reactive.webflux.dto.S3File;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

class S3DummyStorageServiceTest {
    private final S3DummyStorageService s3DummyStorageService = new S3DummyStorageService();

    @Test
    void shouldUploadFileSuccessfully() {
        String fileName = "test.txt";
        byte[] fileContent = new byte[]{1, 2, 3};

        StepVerifier.create(s3DummyStorageService.uploadFile(fileName, fileContent))
                .expectNext(new S3File("s3://dummy-bucket/" + fileName, "dummy-checksum"))
                .verifyComplete();
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenFileContentIsNull() {
        Throwable throwable = Assertions.assertThrows(NullPointerException.class, () -> {
            s3DummyStorageService.uploadFile("test.txt", null);
        });

        Assertions.assertEquals("fileContent is marked non-null but is null", throwable.getMessage());
    }

    @Test
    void shouldThrowIllegalArgumentExceptionWhenFileNameIsNull() {
        Throwable throwable = Assertions.assertThrows(NullPointerException.class, () -> {
            s3DummyStorageService.uploadFile(null, new byte[]{1, 2, 3});
        });

        Assertions.assertEquals("fileName is marked non-null but is null", throwable.getMessage());
    }
}
