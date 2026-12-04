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
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import org.toehisa.cas.storage.configuration.CASConfiguration;
import org.toehisa.cas.upload.internal.UploadSessionCoordinator;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ChunkReceiverControllerIT {

    private static final int MAX_CHUNKS = 10;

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
        registry.add("cas.storage.max-file-size-gb", () -> MAX_CHUNKS);
        registry.add("cas.storage.chunk-size-mb", () -> 1024);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private UploadSessionCoordinator sessionCoordinator;

    @Autowired
    private CASConfiguration configuration;

    private HttpClient httpClient;
    private Path stagingDir;
    private URI uploadUri;

    @BeforeEach
    void setUp() throws IOException {
        stagingDir = configuration.stagingPath();
        cleanDirectory(stagingDir);
        uploadUri = URI.create("http://localhost:" + port + "/upload");
        httpClient = HttpClient.newHttpClient();
    }

    @AfterEach
    void tearDown() {
        if (httpClient != null) {
            httpClient.close();
        }
    }

    @Test
    void uploadSingleChunk_WritesExactBytesToStagingDirectory() throws Exception {
        String sessionId = "550e8400-e29b-41d4-a716-446655440000";
        byte[] payload = randomBytes(256 * 1024); // 256 KB

        HttpRequest request = HttpRequest.newBuilder(uploadUri)
                .header("Content-Type", "application/octet-stream")
                .header("X-Session-Id", sessionId)
                .header("X-Chunk-Number", "0")
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode());
        assertEquals("chunk 0 saved", response.body());

        Path savedChunk = stagingDir.resolve(sessionId).resolve("chunk_0");
        assertTrue(Files.isRegularFile(savedChunk), "Файл чанка должен появиться на диске");
        assertArrayEquals(payload, Files.readAllBytes(savedChunk));

        assertTrue(sessionCoordinator.tryLockCompletion(sessionId));
        sessionCoordinator.releaseCompletion(sessionId);
    }

    @Test
    void uploadMultipleChunksConcurrently_SavesAllChunksIntact() throws Exception {
        String sessionId = "concurrent-session-42";
        int totalChunks = 6;
        byte[][] payloads = new byte[totalChunks][];
        for (int i = 0; i < totalChunks; i++) {
            payloads[i] = randomBytes(64 * 1024 + i * 1024);
        }

        List<CompletableFuture<HttpResponse<String>>> futures = IntStream.range(0, totalChunks)
                .mapToObj(chunkIdx -> {
                    HttpRequest req = HttpRequest.newBuilder(uploadUri)
                            .header("X-Session-Id", sessionId)
                            .header("X-Chunk-Number", String.valueOf(chunkIdx))
                            .POST(HttpRequest.BodyPublishers.ofByteArray(payloads[chunkIdx]))
                            .build();
                    return httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString());
                })
                .toList();

        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();

        for (int i = 0; i < totalChunks; i++) {
            assertEquals(200, futures.get(i).join().statusCode());
            Path chunkFile = stagingDir.resolve(sessionId).resolve("chunk_" + i);
            assertTrue(Files.isRegularFile(chunkFile));
            assertArrayEquals(payloads[i], Files.readAllBytes(chunkFile));
        }

        assertTrue(sessionCoordinator.tryLockCompletion(sessionId));
        sessionCoordinator.releaseCompletion(sessionId);
    }

    @Test
    void uploadWhenSessionIsCompleting_Returns409ConflictAndWritesNothing() throws Exception {
        String sessionId = "completing-session-99";
        assertTrue(sessionCoordinator.tryLockCompletion(sessionId));

        try {
            HttpResponse<String> response = sendChunk(sessionId, "0", randomBytes(1024));
            assertEquals(409, response.statusCode());
            assertFalse(Files.exists(stagingDir.resolve(sessionId)));
        } finally {
            sessionCoordinator.releaseCompletion(sessionId);
        }
    }

    @Test
    void retrySameChunk_OverwritesExistingFileCleanly() throws Exception {
        String sessionId = "retry-session-1";
        byte[] firstAttempt = randomBytes(16 * 1024);
        byte[] secondAttempt = randomBytes(32 * 1024);

        HttpResponse<String> resp1 = sendChunk(sessionId, "0", firstAttempt);
        HttpResponse<String> resp2 = sendChunk(sessionId, "0", secondAttempt);

        assertEquals(200, resp1.statusCode());
        assertEquals(200, resp2.statusCode());

        Path chunkFile = stagingDir.resolve(sessionId).resolve("chunk_0");
        assertArrayEquals(secondAttempt, Files.readAllBytes(chunkFile));
    }

    @Test
    void pathTraversalSessionId_RejectedWith400AndNothingWrittenToDisk() throws Exception {
        HttpResponse<String> response = sendChunk("../../evil-session", "0", new byte[]{1, 2, 3});

        assertEquals(400, response.statusCode());
        try (var files = Files.list(stagingDir)) {
            assertEquals(0, files.count(), "Staging-директория должна остаться пустой");
        }
    }

    @Test
    void chunkNumberExceedingMaxLimit_FailsAndReleasesSessionLock() throws Exception {
        String sessionId = "limit-test-session";
        HttpResponse<String> response = sendChunk(sessionId, String.valueOf(MAX_CHUNKS), new byte[]{1, 2, 3});

        assertTrue(response.statusCode() >= 400);
        assertFalse(Files.exists(stagingDir.resolve(sessionId)));

        assertTrue(sessionCoordinator.tryLockCompletion(sessionId));
        sessionCoordinator.releaseCompletion(sessionId);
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

    private HttpResponse<String> sendChunk(String sessionId, String chunkNumber, byte[] data) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uploadUri)
                .header("X-Session-Id", sessionId)
                .header("X-Chunk-Number", chunkNumber)
                .POST(HttpRequest.BodyPublishers.ofByteArray(data))
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private static byte[] randomBytes(int size) {
        byte[] bytes = new byte[size];
        ThreadLocalRandom.current().nextBytes(bytes);
        return bytes;
    }
}