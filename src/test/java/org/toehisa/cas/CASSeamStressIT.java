package org.toehisa.cas;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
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
import org.toehisa.cas.metadata.persistence.LogicalFileRepository;
import org.toehisa.cas.storage.configuration.CASConfiguration;
import org.toehisa.cas.storage.persistence.PhysicalFileRepository;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CASSeamStressIT {

    private static final Pattern UUID_PATTERN =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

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

    @Autowired
    private CASConfiguration configuration;

    @Autowired
    private PhysicalFileRepository physicalFileRepository;

    @Autowired
    private LogicalFileRepository logicalFileRepository;

    private HttpClient httpClient;
    private String baseUrl;
    private Path stagingDir;
    private Path blobsDir;

    @BeforeEach
    void setUp() throws IOException {
        baseUrl = "http://localhost:" + port;
        httpClient = HttpClient.newHttpClient();
        stagingDir = configuration.stagingPath();
        blobsDir = configuration.blobsPath();

        logicalFileRepository.deleteAll();
        physicalFileRepository.deleteAll();
        cleanDirectory(stagingDir);
        cleanDirectory(blobsDir);
    }

    @AfterEach
    void tearDown() {
        if (httpClient != null) {
            httpClient.close();
        }
    }

    /**
     * СТЫК 1: HTTP-заголовки -> UploadController -> ChunkStorage (граница доверия и ФС).
     * Инвариант: клиент не может выйти за пределы директории staging/ через X-Session-Id.
     */
    @Test
    void seam1_PathTraversalInSessionId_MustNotEscapeStagingDirectory() throws Exception {
        String maliciousSessionId = "../escaped-outside-staging";
        HttpResponse<String> resp = uploadChunk(maliciousSessionId, 0, "evil-payload".getBytes());

        assertTrue(resp.statusCode() >= 400 && resp.statusCode() < 500,
                "Ожидался 4xx при попытке path traversal, но вернулся: " + resp.statusCode());
        assertFalse(Files.exists(tempDir.resolve("escaped-outside-staging")),
                "УЯЗВИМОСТЬ: чанк записался за пределы stagingDir!");
    }

    /**
     * СТЫК 2: UploadController -> ChunksBuilderService -> MetadataService (неполная сборка).
     * Инвариант: если заявлено 3 чанка, а загружены только 0 и 2 (дырка в последовательности),
     * сборка обязана завершиться клиентской ошибкой (4xx), в blobs/ не должно появиться мусора,
     * а временные файлы не должны утечь в никуда.
     */
    @Test
    @Timeout(value = 15, unit = TimeUnit.SECONDS)
    void seam2_MissingMiddleChunkOnComplete_MustFailCleanlyWith4xxAndLeaveNoBlob() throws Exception {
        String sessionId = "broken-seq-" + UUID.randomUUID();
        byte[] chunk0 = "part-0".getBytes(StandardCharsets.UTF_8);
        byte[] chunk1 = "part-1".getBytes(StandardCharsets.UTF_8);
        byte[] chunk2 = "part-2".getBytes(StandardCharsets.UTF_8);

        HttpResponse<String> resp0 = uploadChunkWithTimeout(sessionId, 0, chunk0, Duration.ofSeconds(5));
        assertEquals(200, resp0.statusCode(), "Не удалось загрузить 0-й чанк");

        // Намеренно пропускаем chunk #1
        HttpResponse<String> resp2 = uploadChunkWithTimeout(sessionId, 2, chunk2, Duration.ofSeconds(5));
        assertEquals(200, resp2.statusCode(), "Не удалось загрузить 2-й чанк");

        HttpResponse<String> completeResp = completeUploadWithTimeout(
                sessionId, 3, "recovered.bin", "application/octet-stream", Duration.ofSeconds(5)
        );

        assertEquals(400, completeResp.statusCode(),
                "Ожидался 400 Bad Request при нехватке чанка, но вернулся: " + completeResp.statusCode()
                        + ", тело: " + completeResp.body());

        try (var stream = Files.walk(blobsDir, 5)) {
            long blobFilesCount = stream.filter(Files::isRegularFile).count();
            assertEquals(0L, blobFilesCount,
                    "В blobs/ не должен попадать недособранный файл!");
        }

        // Проверяем, что загруженные чанки пережили неудачный /complete
        Path sessionDir = stagingDir.resolve(sessionId);
        assertTrue(Files.isRegularFile(sessionDir.resolve("chunk_0")), "chunk_0 не должен был удалиться после 400");
        assertTrue(Files.isRegularFile(sessionDir.resolve("chunk_2")), "chunk_2 не должен был удалиться после 400");

        // Досылаем потерянный chunk #1 и повторяем сборку
        HttpResponse<String> resp1 = uploadChunkWithTimeout(sessionId, 1, chunk1, Duration.ofSeconds(5));
        assertEquals(200, resp1.statusCode(), "Не удалось догрузить 1-й чанк");

        HttpResponse<String> retryCompleteResp = completeUploadWithTimeout(
                sessionId, 3, "recovered.bin", "application/octet-stream", Duration.ofSeconds(5)
        );
        assertEquals(201, retryCompleteResp.statusCode(),
                "Повторный /complete после догрузки чанка обязан вернуть 201, но вернул: "
                        + retryCompleteResp.statusCode() + ", тело: " + retryCompleteResp.body());

        try (var stream = Files.walk(blobsDir, 5)) {
            List<Path> blobFiles = stream.filter(Files::isRegularFile).toList();
            assertEquals(1, blobFiles.size(), "В blobs/ должен появиться ровно 1 собранный файл");
            assertEquals("part-0part-1part-2", Files.readString(blobFiles.getFirst()),
                    "Содержимое собранного файла повреждено или нарушен порядок чанков");
        }

        assertFalse(Files.exists(sessionDir),
                "Папка сессии в staging/ должна быть удалена после успешной регистрации файла");
    }

    /**
     * СТЫК 3: Гонка на завершении сессии (UploadController -> ChunksBuilderService -> CASEngine -> БД).
     * Инвариант: два одновременных POST /upload/complete на один и тот же sessionId (ретрай клиента)
     * не должны приводить к 500 Internal Server Error или двойной сборке. Ровно один запрос получает 201,
     * второй — корректный 404/409.
     */
    @Test
    void seam3_ConcurrentCompleteForSameSession_MustNotRaceOrReturn500() throws Exception {
        String sessionId = "race-session-" + UUID.randomUUID();
        byte[] data = new byte[512 * 1024];
        ThreadLocalRandom.current().nextBytes(data);

        assertEquals(200, uploadChunk(sessionId, 0, data).statusCode());

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch startGun = new CountDownLatch(1);

        Callable<HttpResponse<String>> task = () -> {
            ready.countDown();
            startGun.await();
            return completeUpload(sessionId, 1, "race.bin", "application/octet-stream");
        };

        Future<HttpResponse<String>> f1 = pool.submit(task);
        Future<HttpResponse<String>> f2 = pool.submit(task);

        ready.await();
        startGun.countDown();

        HttpResponse<String> r1 = f1.get(10, TimeUnit.SECONDS);
        HttpResponse<String> r2 = f2.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();

        List<Integer> statuses = List.of(r1.statusCode(), r2.statusCode());
        assertFalse(statuses.contains(500), "Гонка привела к 500 Internal Server Error: " + statuses);
        assertEquals(1, statuses.stream().filter(s -> s == 201).count(),
                "Ровно один из параллельных запросов должен вернуть 201, фактически: " + statuses);
    }

    /**
     * СТЫК 4: DownloadController -> MetadataService -> ФС (битый ввод и рассинхрон БД с диском).
     * Инвариант:
     * 4a) Невалидный UUID в URL должен отдавать 400 Bad Request, а не ронять контроллер с 500 IllegalArgumentException.
     * 4b) Если запись в БД есть, но физический блоб на диске пропал/повреждён, контроллер не должен отдавать пустой 200 OK.
     */
    @Test
    void seam4_InvalidUuidAndMissingPhysicalBlobOnDisk_MustBeHandledExplicitly() throws Exception {
        // 4a: Невалидный UUID
        HttpResponse<byte[]> badUuidResp = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/files/not-a-valid-uuid")).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray()
        );
        assertEquals(400, badUuidResp.statusCode(),
                "Невалидный UUID должен возвращать 400, а не: " + badUuidResp.statusCode());

        // 4b: Загружаем валидный файл, затем удаляем физический блоб с диска (имитация сбоя ФС)
        String sessionId = "orphan-db-" + UUID.randomUUID();
        assertEquals(200, uploadChunk(sessionId, 0, "important-data".getBytes()).statusCode());
        HttpResponse<String> completeResp = completeUpload(sessionId, 1, "ghost.txt", "text/plain");
        assertEquals(201, completeResp.statusCode());

        Matcher matcher = UUID_PATTERN.matcher(completeResp.body());
        assertTrue(matcher.find());
        UUID fileId = UUID.fromString(matcher.group());

        // Удаляем все файлы внутри blobsDir
        try (var stream = Files.walk(blobsDir)) {
            stream.filter(Files::isRegularFile).forEach(p -> {
                try {
                    Files.delete(p);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
        }

        HttpResponse<byte[]> ghostResp = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/files/" + fileId)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray()
        );
        assertNotEquals(200, ghostResp.statusCode(),
                "При отсутствии физического файла на диске нельзя отдавать 200 OK!");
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

    private HttpResponse<String> uploadChunk(String sessionId, int chunkNumber, byte[] data) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/upload"))
                .header("X-Session-Id", sessionId)
                .header("X-Chunk-Number", String.valueOf(chunkNumber))
                .POST(HttpRequest.BodyPublishers.ofByteArray(data))
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> completeUpload(String sessionId, int totalChunks, String fileName, String fileType) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/upload/complete"))
                .header("X-Session-Id", sessionId)
                .header("X-Total-Chunks", String.valueOf(totalChunks))
                .header("X-File-Name", fileName)
                .header("X-File-Type", fileType)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> uploadChunkWithTimeout(String sessionId, int chunkNumber, byte[] data, Duration timeout) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/upload"))
                .timeout(timeout)
                .header("X-Session-Id", sessionId)
                .header("X-Chunk-Number", String.valueOf(chunkNumber))
                .POST(HttpRequest.BodyPublishers.ofByteArray(data))
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> completeUploadWithTimeout(String sessionId, int totalChunks, String fileName, String fileType, Duration timeout) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/upload/complete"))
                .timeout(timeout)
                .header("X-Session-Id", sessionId)
                .header("X-Total-Chunks", String.valueOf(totalChunks))
                .header("X-File-Name", fileName)
                .header("X-File-Type", fileType)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }
}