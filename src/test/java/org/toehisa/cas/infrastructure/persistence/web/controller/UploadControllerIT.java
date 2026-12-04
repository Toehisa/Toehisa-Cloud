package org.toehisa.cas.infrastructure.persistence.web.controller;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import org.toehisa.cas.metadata.MetadataService;
import org.toehisa.cas.storage.configuration.CASConfiguration;
import org.toehisa.cas.upload.internal.UploadSessionCoordinator;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class UploadControllerIT {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17-alpine")
            .withDatabaseName("cas_db")
            .withUsername("cas_migrator")
            .withPassword("cas_migrator_secret")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("docker/postgres/init.sql"),
                    "/docker-entrypoint-initdb.d/init.sql"
            );

    @TempDir
    static Path tempDir;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("cas.storage.root", () -> tempDir.toAbsolutePath().toString());
    }

    @LocalServerPort
    private int port;

    @MockitoBean
    private MetadataService metadataService;

    @Autowired
    private UploadSessionCoordinator sessionCoordinator;

    @Autowired
    private CASConfiguration configuration;

    private HttpClient httpClient;
    private URI uploadUri;
    private URI completeUri;
    private Path stagingDir;

    @BeforeEach
    void setUp() throws IOException {
        uploadUri = URI.create("http://localhost:" + port + "/upload");
        completeUri = URI.create("http://localhost:" + port + "/upload/complete");
        stagingDir = configuration.stagingPath();
        cleanDirectory(stagingDir);
        httpClient = HttpClient.newHttpClient();
    }

    @AfterEach
    void tearDown() {
        if (httpClient != null) {
            httpClient.close();
        }
    }

    @Test
    void fullUploadAndCompleteFlow_AssemblesExactFileAndCleansStaging() throws Exception {
        String sessionId = "e2e-session-1";
        byte[] chunk0 = randomBytes(128 * 1024);
        byte[] chunk1 = randomBytes(256 * 1024);
        byte[] chunk2 = randomBytes(64 * 1024);
        byte[] expectedFullFile = concat(chunk0, chunk1, chunk2);

        UUID expectedFileId = UUID.randomUUID();
        AtomicReference<byte[]> capturedAssembledBytes = new AtomicReference<>();

        when(metadataService.registerFile(any(Path.class), eq("archive.tar.zst"), eq("application/zstd")))
                .thenAnswer(invocation -> {
                    Path assembledPath = invocation.getArgument(0);
                    capturedAssembledBytes.set(Files.readAllBytes(assembledPath));
                    return expectedFileId;
                });

        assertEquals(200, sendChunk(sessionId, 0, chunk0).statusCode());
        assertEquals(200, sendChunk(sessionId, 1, chunk1).statusCode());
        assertEquals(200, sendChunk(sessionId, 2, chunk2).statusCode());

        HttpResponse<String> completeResp = sendComplete(sessionId, 3, "archive.tar.zst", "application/zstd");

        assertEquals(201, completeResp.statusCode());
        assertEquals(expectedFileId.toString(), completeResp.body());
        assertArrayEquals(expectedFullFile, capturedAssembledBytes.get());
        assertFalse(Files.exists(stagingDir.resolve(sessionId)), "Staging-директория сессии должна быть удалена после сборки");
    }

    @Test
    void completeWhileChunkIsUploading_Returns409AndAllowsRetryAfterChunkFinishes() throws Exception {
        String sessionId = "race-upload-complete";
        byte[] chunk0 = randomBytes(32 * 1024);

        assertEquals(200, sendChunk(sessionId, 0, chunk0).statusCode());

        assertTrue(sessionCoordinator.tryLockChunkUpload(sessionId));
        try {
            HttpResponse<String> conflictResp = sendComplete(sessionId, 1, "file.bin", "application/octet-stream");
            assertEquals(409, conflictResp.statusCode());
            verifyNoInteractions(metadataService);
        } finally {
            sessionCoordinator.releaseChunkUpload(sessionId);
        }

        UUID fileId = UUID.randomUUID();
        when(metadataService.registerFile(any(Path.class), eq("file.bin"), eq("application/octet-stream")))
                .thenReturn(fileId);

        HttpResponse<String> okResp = sendComplete(sessionId, 1, "file.bin", "application/octet-stream");
        assertEquals(201, okResp.statusCode());
        assertEquals(fileId.toString(), okResp.body());
    }

    @Test
    void concurrentCompleteRequests_OnlyOneSucceedsSecondGets409() throws Exception {
        String sessionId = "double-complete-session";
        assertEquals(200, sendChunk(sessionId, 0, randomBytes(16 * 1024)).statusCode());

        CountDownLatch insideRegister = new CountDownLatch(1);
        CountDownLatch allowFinish = new CountDownLatch(1);
        UUID fileId = UUID.randomUUID();

        when(metadataService.registerFile(any(Path.class), eq("data.bin"), eq("application/octet-stream")))
                .thenAnswer(invocation -> {
                    insideRegister.countDown();
                    assertTrue(allowFinish.await(5, TimeUnit.SECONDS));
                    return fileId;
                });

        CompletableFuture<HttpResponse<String>> firstRequest = sendCompleteAsync(sessionId, 1, "data.bin", "application/octet-stream");
        assertTrue(insideRegister.await(5, TimeUnit.SECONDS), "Первый запрос должен войти в критическую секцию");

        HttpResponse<String> secondResponse = sendComplete(sessionId, 1, "data.bin", "application/octet-stream");
        assertEquals(409, secondResponse.statusCode());

        allowFinish.countDown();
        HttpResponse<String> firstResponse = firstRequest.get(5, TimeUnit.SECONDS);
        assertEquals(201, firstResponse.statusCode());
        assertEquals(fileId.toString(), firstResponse.body());
        verify(metadataService, times(1)).registerFile(any(), any(), any());
    }

    @Test
    void incompleteUpload_Returns400AndReleasesLockForSubsequentAttempt() throws Exception {
        String sessionId = "incomplete-session";
        byte[] chunk0 = randomBytes(16 * 1024);
        byte[] chunk1 = randomBytes(16 * 1024);

        assertEquals(200, sendChunk(sessionId, 0, chunk0).statusCode());

        HttpResponse<String> badResp = sendComplete(sessionId, 2, "video.mp4", "video/mp4");
        assertEquals(400, badResp.statusCode());
        verifyNoInteractions(metadataService);

        assertEquals(200, sendChunk(sessionId, 1, chunk1).statusCode());

        UUID fileId = UUID.randomUUID();
        when(metadataService.registerFile(any(Path.class), eq("video.mp4"), eq("video/mp4")))
                .thenReturn(fileId);

        HttpResponse<String> okResp = sendComplete(sessionId, 2, "video.mp4", "video/mp4");
        assertEquals(201, okResp.statusCode());
    }

    private static void cleanDirectory(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (var stream = Files.walk(dir)) {
            stream.filter(path -> !path.equals(dir))
                    .sorted(Comparator.reverseOrder())
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    });
        }
    }

    private HttpResponse<String> sendChunk(String sessionId, int chunkNumber, byte[] data) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uploadUri)
                .header("X-Session-Id", sessionId)
                .header("X-Chunk-Number", String.valueOf(chunkNumber))
                .POST(HttpRequest.BodyPublishers.ofByteArray(data))
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> sendComplete(String sessionId, int totalChunks, String fileName, String contentType) throws Exception {
        return sendCompleteAsync(sessionId, totalChunks, fileName, contentType).get(5, TimeUnit.SECONDS);
    }

    private CompletableFuture<HttpResponse<String>> sendCompleteAsync(String sessionId, int totalChunks, String fileName, String fileType) {
        HttpRequest req = HttpRequest.newBuilder(completeUri)
                .header("X-Session-Id", sessionId)
                .header("X-Total-Chunks", String.valueOf(totalChunks))
                .header("X-File-Name", fileName)
                .header("X-File-Type", fileType)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString());
    }

    private static byte[] randomBytes(int size) {
        byte[] bytes = new byte[size];
        ThreadLocalRandom.current().nextBytes(bytes);
        return bytes;
    }

    private static byte[] concat(byte[]... arrays) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] arr : arrays) {
            out.write(arr);
        }
        return out.toByteArray();
    }
}