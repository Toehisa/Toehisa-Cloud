package org.toehisa.cas;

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
import org.toehisa.cas.metadata.persistence.LogicalFileRepository;
import org.toehisa.cas.storage.configuration.CASConfiguration;
import org.toehisa.cas.storage.persistence.PhysicalFileRepository;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CASFullCycleIT {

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

    @Test
    void fullCycle_UploadOutOfOrder_Assemble_StoreInDb_AndDownloadWithETag() throws Exception {
        String sessionId = "e2e-session-" + UUID.randomUUID();
        int chunkSize = 256 * 1024;
        int totalChunks = 4;
        byte[] originalFile = randomBytes(chunkSize * totalChunks);

        for (int idx : List.of(2, 0, 3, 1)) {
            byte[] slice = Arrays.copyOfRange(originalFile, idx * chunkSize, (idx + 1) * chunkSize);
            HttpResponse<String> chunkResp = uploadChunk(sessionId, idx, slice);
            assertEquals(200, chunkResp.statusCode());
        }

        HttpResponse<String> completeResp = completeUpload(sessionId, totalChunks, "archive_report.bin", "application/octet-stream");
        assertEquals(201, completeResp.statusCode(), "Ожидался 201 Created при сборке, ответ: " + completeResp.body());

        UUID fileId = extractUuid(completeResp.body());
        assertFalse(Files.exists(stagingDir.resolve(sessionId)), "Папка сессии в staging должна удаляться после сборки");

        HttpRequest downloadReq = HttpRequest.newBuilder(URI.create(baseUrl + "/files/" + fileId))
                .GET()
                .build();
        HttpResponse<byte[]> downloadResp = httpClient.send(downloadReq, HttpResponse.BodyHandlers.ofByteArray());

        assertEquals(200, downloadResp.statusCode());
        assertArrayEquals(originalFile, downloadResp.body());
        assertEquals("application/octet-stream", downloadResp.headers().firstValue("Content-Type").orElse(""));
        assertTrue(downloadResp.headers().firstValue("Content-Disposition").orElse("").contains("archive_report.bin"));

        String etag = downloadResp.headers().firstValue("ETag").orElseThrow(() -> new AssertionError("Отсутствует заголовок ETag"));

        HttpRequest cachedReq = HttpRequest.newBuilder(URI.create(baseUrl + "/files/" + fileId))
                .header("If-None-Match", etag)
                .GET()
                .build();
        HttpResponse<byte[]> cachedResp = httpClient.send(cachedReq, HttpResponse.BodyHandlers.ofByteArray());

        assertEquals(304, cachedResp.statusCode());
        assertEquals(0, cachedResp.body().length);
    }

    @Test
    void deduplication_UploadingIdenticalContentTwice_CreatesTwoLogicalFilesButSinglePhysicalBlob() throws Exception {
        byte[] content = randomBytes(128 * 1024);

        String session1 = "dedup-1-" + UUID.randomUUID();
        assertEquals(200, uploadChunk(session1, 0, content).statusCode());
        HttpResponse<String> resp1 = completeUpload(session1, 1, "first_copy.dat", "application/octet-stream");
        assertEquals(201, resp1.statusCode());
        UUID id1 = extractUuid(resp1.body());

        String session2 = "dedup-2-" + UUID.randomUUID();
        assertEquals(200, uploadChunk(session2, 0, content).statusCode());
        HttpResponse<String> resp2 = completeUpload(session2, 1, "second_copy.dat", "application/octet-stream");
        assertEquals(201, resp2.statusCode());
        UUID id2 = extractUuid(resp2.body());

        assertNotEquals(id1, id2);

        HttpResponse<byte[]> file1 = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/files/" + id1)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray()
        );
        HttpResponse<byte[]> file2 = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/files/" + id2)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray()
        );

        assertEquals(200, file1.statusCode());
        assertEquals(200, file2.statusCode());
        assertEquals(file1.headers().firstValue("ETag"), file2.headers().firstValue("ETag"));
        assertArrayEquals(content, file1.body());
        assertArrayEquals(content, file2.body());

        try (var stream = Files.walk(blobsDir)) {
            long blobCount = stream.filter(Files::isRegularFile).count();
            assertEquals(1L, blobCount);
        }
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

    private static UUID extractUuid(String responseBody) {
        Matcher matcher = UUID_PATTERN.matcher(responseBody);
        assertTrue(matcher.find(), "В ответе /upload/complete не найден UUID: " + responseBody);
        return UUID.fromString(matcher.group());
    }

    private static byte[] randomBytes(int size) {
        byte[] bytes = new byte[size];
        ThreadLocalRandom.current().nextBytes(bytes);
        return bytes;
    }
}