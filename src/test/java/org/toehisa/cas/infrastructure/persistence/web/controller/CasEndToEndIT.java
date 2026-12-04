package org.toehisa.cas.infrastructure.persistence.web.controller;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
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
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CasEndToEndIT {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine")
            .withDatabaseName("cas_test")
            .withUsername("postgres")
            .withPassword("postgres");

    @TempDir
    static Path tempDir;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("cas.storage.root", () -> tempDir.resolve("cas-root").toAbsolutePath().toString());
        registry.add("cas.storage.hash-algorithm", () -> "SHA-256");
        registry.add("cas.storage.max-file-size-gb", () -> 1);
        registry.add("cas.storage.chunk-size-mb", () -> 5);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private CASConfiguration configuration;

    @Autowired
    private UploadSessionCoordinator sessionCoordinator;

    private HttpClient httpClient;
    private URI uploadUri;
    private URI completeUri;
    private String filesBaseUrl;

    @BeforeAll
    static void initRoles() throws Exception {
        try (Connection conn = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement stmt = conn.createStatement()) {
            stmt.execute("""
                    DO $$
                    BEGIN
                        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'cas_migrator') THEN
                            CREATE ROLE cas_migrator LOGIN PASSWORD 'cas_migrator_secret' SUPERUSER;
                        END IF;
                        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'cas_app') THEN
                            CREATE ROLE cas_app LOGIN PASSWORD 'cas_app_secret';
                        END IF;
                    END
                    $$;
                    """);
        }
    }

    @BeforeEach
    void setUp() {
        uploadUri = URI.create("http://localhost:" + port + "/upload");
        completeUri = URI.create("http://localhost:" + port + "/upload/complete");
        filesBaseUrl = "http://localhost:" + port + "/files/";
        httpClient = HttpClient.newHttpClient();
    }

    @AfterEach
    void tearDown() {
        if (httpClient != null) {
            httpClient.close();
        }
    }

    @Test
    void fullLifecycle_ParallelChunkUploadCompleteAndDownloadWithEtag() throws Exception {
        String sessionId = UUID.randomUUID().toString();
        int totalChunks = 4;
        byte[][] chunks = new byte[totalChunks][];
        for (int i = 0; i < totalChunks; i++) {
            chunks[i] = randomBytes(128 * 1024 + i * 4096);
        }
        byte[] expectedBytes = concat(chunks);

        // 1. Грузим все чанки параллельно
        List<CompletableFuture<HttpResponse<String>>> uploadFutures = IntStream.range(0, totalChunks)
                .mapToObj(idx -> sendChunkAsync(sessionId, idx, chunks[idx]))
                .toList();
        CompletableFuture.allOf(uploadFutures.toArray(CompletableFuture[]::new)).join();
        for (var future : uploadFutures) {
            assertEquals(200, future.join().statusCode());
        }

        // 2. Завершаем загрузку и получаем UUID логического файла
        HttpResponse<String> completeResp = sendComplete(sessionId, totalChunks, "backup.tar.zst", "application/zstd");
        assertEquals(201, completeResp.statusCode());
        UUID fileId = UUID.fromString(completeResp.body());

        // Staging-директория сессии должна быть вычищена
        assertFalse(Files.exists(configuration.stagingPath().resolve(sessionId)));

        // 3. Скачиваем файл и проверяем побайтовую идентичность и заголовки
        HttpResponse<byte[]> downloadResp = httpClient.send(
                HttpRequest.newBuilder(URI.create(filesBaseUrl + fileId)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray()
        );
        assertEquals(200, downloadResp.statusCode());
        assertEquals("application/zstd", downloadResp.headers().firstValue("Content-Type").orElseThrow());
        assertEquals("attachment; filename=\"backup.tar.zst\"",
                downloadResp.headers().firstValue("Content-Disposition").orElseThrow());
        assertArrayEquals(expectedBytes, downloadResp.body());

        String etag = downloadResp.headers().firstValue("ETag").orElseThrow();

        // 4. Повторный запрос с If-None-Match должен вернуть 304 Not Modified без тела
        HttpResponse<byte[]> cachedResp = httpClient.send(
                HttpRequest.newBuilder(URI.create(filesBaseUrl + fileId))
                        .header("If-None-Match", etag)
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofByteArray()
        );
        assertEquals(304, cachedResp.statusCode());
        assertEquals(0, cachedResp.body().length);
    }

    @Test
    void deduplication_IdenticalContentSharesPhysicalBlobAcrossDifferentLogicalFiles() throws Exception {
        byte[] sharedPayload = randomBytes(256 * 1024);
        long blobsCountBefore = countFilesInBlobsDir();

        // Первая загрузка
        String session1 = UUID.randomUUID().toString();
        assertEquals(200, sendChunkAsync(session1, 0, sharedPayload).join().statusCode());
        HttpResponse<String> complete1 = sendComplete(session1, 1, "report-v1.bin", "application/octet-stream");
        assertEquals(201, complete1.statusCode());
        UUID fileId1 = UUID.fromString(complete1.body());

        long blobsCountAfterFirst = countFilesInBlobsDir();
        assertEquals(blobsCountBefore + 1, blobsCountAfterFirst);

        // Вторая загрузка точно таких же байтов под другим именем
        String session2 = UUID.randomUUID().toString();
        assertEquals(200, sendChunkAsync(session2, 0, sharedPayload).join().statusCode());
        HttpResponse<String> complete2 = sendComplete(session2, 1, "report-copy.bin", "application/octet-stream");
        assertEquals(201, complete2.statusCode());
        UUID fileId2 = UUID.fromString(complete2.body());

        assertNotEquals(fileId1, fileId2, "Логические файлы должны получить разные UUID");
        assertEquals(blobsCountAfterFirst, countFilesInBlobsDir(), "Физический блоб на диске не должен дублироваться");

        // Оба UUID отдают одинаковый ETag и одинаковое содержимое
        HttpResponse<byte[]> dl1 = downloadFile(fileId1);
        HttpResponse<byte[]> dl2 = downloadFile(fileId2);

        assertEquals(200, dl1.statusCode());
        assertEquals(200, dl2.statusCode());
        assertEquals(dl1.headers().firstValue("ETag"), dl2.headers().firstValue("ETag"));
        assertArrayEquals(sharedPayload, dl1.body());
        assertArrayEquals(sharedPayload, dl2.body());
    }

    @Test
    void raceProtection_CompleteRejectedWith409WhileChunkInProgressAndSucceedsAfter() throws Exception {
        String sessionId = UUID.randomUUID().toString();
        byte[] chunk0 = randomBytes(64 * 1024);
        byte[] chunk1 = randomBytes(64 * 1024);

        assertEquals(200, sendChunkAsync(sessionId, 0, chunk0).join().statusCode());

        // Имитируем незавершённую загрузку 1-го чанка
        assertTrue(sessionCoordinator.tryLockChunkUpload(sessionId));
        try {
            HttpResponse<String> earlyComplete = sendComplete(sessionId, 2, "race.bin", "application/octet-stream");
            assertEquals(409, earlyComplete.statusCode());
        } finally {
            sessionCoordinator.releaseChunkUpload(sessionId);
        }

        // Догружаем 1-й чанк и успешно завершаем
        assertEquals(200, sendChunkAsync(sessionId, 1, chunk1).join().statusCode());
        HttpResponse<String> finalComplete = sendComplete(sessionId, 2, "race.bin", "application/octet-stream");
        assertEquals(201, finalComplete.statusCode());

        HttpResponse<byte[]> downloaded = downloadFile(UUID.fromString(finalComplete.body()));
        assertEquals(200, downloaded.statusCode());
        assertArrayEquals(concat(chunk0, chunk1), downloaded.body());
    }

    private CompletableFuture<HttpResponse<String>> sendChunkAsync(String sessionId, int chunkNumber, byte[] data) {
        HttpRequest req = HttpRequest.newBuilder(uploadUri)
                .header("X-Session-Id", sessionId)
                .header("X-Chunk-Number", String.valueOf(chunkNumber))
                .POST(HttpRequest.BodyPublishers.ofByteArray(data))
                .build();
        return httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> sendComplete(String sessionId, int totalChunks, String fileName, String fileType) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(completeUri)
                .header("X-Session-Id", sessionId)
                .header("X-Total-Chunks", String.valueOf(totalChunks))
                .header("X-File-Name", fileName)
                .header("X-File-Type", fileType)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<byte[]> downloadFile(UUID fileId) throws Exception {
        return httpClient.send(
                HttpRequest.newBuilder(URI.create(filesBaseUrl + fileId)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray()
        );
    }

    private long countFilesInBlobsDir() throws IOException {
        if (!Files.exists(configuration.blobsPath())) {
            return 0;
        }
        try (Stream<Path> walk = Files.walk(configuration.blobsPath())) {
            return walk.filter(Files::isRegularFile).count();
        }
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