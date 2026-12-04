package org.toehisa.cas;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import org.toehisa.cas.storage.configuration.CASConfiguration;
import org.toehisa.cas.storage.engine.CASEngine;
import org.toehisa.cas.storage.internal.FileSharder;
import org.toehisa.cas.storage.persistence.PhysicalFile;
import org.toehisa.cas.storage.persistence.PhysicalFileRepository;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class CASEngineConcurrencyTest {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine")
            .withDatabaseName("cas_db")
            .withUsername("cas_migrator")
            .withPassword("cas_migrator_secret")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("docker/postgres/init.sql"),
                    "/docker-entrypoint-initdb.d/init.sql"
            );

    @TempDir
    static Path storageRoot;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("cas.storage.root", () -> storageRoot.toAbsolutePath().toString());
    }

    @Autowired
    private CASEngine casEngine;

    @Autowired
    private PhysicalFileRepository repository;

    @Autowired
    private CASConfiguration configuration;

    @Autowired
    private FileSharder sharder;

    private Path blobsRoot;
    private Path tempDir;

    @BeforeEach
    void setUp() throws IOException {
        repository.deleteAll();
        blobsRoot = configuration.blobsPath();
        tempDir = Files.createTempDirectory(storageRoot, "cas-concurrency-test-");
    }

    @AfterEach
    void tearDown() throws IOException {
        if (tempDir != null && Files.exists(tempDir)) {
            try (Stream<Path> walk = Files.walk(tempDir)) {
                walk.sorted(Comparator.reverseOrder())
                        .forEach(path -> {
                            try {
                                Files.deleteIfExists(path);
                            } catch (IOException ignored) {
                            }
                        });
            }
        }
    }

    @Test
    void shouldDeduplicateAndIncrementPresenceAtomicallyUnderConcurrentLoad() throws Exception {
        int threads = 16;
        byte[] payload = ("concurrent-payload-" + Instant.now()).getBytes(StandardCharsets.UTF_8);

        List<Path> incomingFiles = new ArrayList<>(threads);
        for (int i = 0; i < threads; i++) {
            Path file = tempDir.resolve("upload-" + i + ".bin");
            Files.write(file, payload);
            incomingFiles.add(file);
        }

        CountDownLatch readyLatch = new CountDownLatch(threads);
        CountDownLatch startGate = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Callable<String>> tasks = new ArrayList<>(threads);
            for (Path file : incomingFiles) {
                tasks.add(() -> {
                    readyLatch.countDown();
                    startGate.await();
                    return casEngine.store(file);
                });
            }

            List<Future<String>> futures = new ArrayList<>(threads);
            for (Callable<String> task : tasks) {
                futures.add(pool.submit(task));
            }

            readyLatch.await();
            startGate.countDown();

            Set<String> returnedHashes = new HashSet<>();
            for (Future<String> future : futures) {
                returnedHashes.add(future.get());
            }

            assertEquals(1, returnedHashes.size(), "Все потоки должны вернуть один и тот же хэш");
            String expectedHash = returnedHashes.iterator().next();

            Path expectedBlobPath = sharder.resolve(blobsRoot, expectedHash);
            assertTrue(Files.isRegularFile(expectedBlobPath), "Физический блоб должен существовать на диске");
            for (Path tempFile : incomingFiles) {
                assertTrue(Files.notExists(tempFile), "Временный файл должен быть удалён после store()");
            }

            PhysicalFile saved = repository.findByHash(expectedHash).orElse(null);
            assertNotNull(saved, "Запись о блобе должна присутствовать в БД");
            assertEquals(threads, saved.presenceCount(),
                    "Счётчик ссылок должен быть строго равен числу конкурентных загрузок");
            assertEquals(payload.length, saved.sizeBytes());
        }
    }
}