package org.toehisa.cas.upload.internal;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.*;

class UploadSessionCoordinatorTest {

    private UploadSessionCoordinator coordinator;

    @BeforeEach
    void setUp() {
        coordinator = new UploadSessionCoordinator();
    }

    @Test
    void shouldAllowParallelChunksAndBlockCompletionUntilAllReleased() throws Exception {
        String sessionId = "session-1";

        assertTrue(coordinator.tryLockChunkUpload(sessionId));
        assertTrue(coordinator.tryLockChunkUpload(sessionId));

        // Пока грузятся чанки, сборка запрещена
        assertFalse(coordinator.tryLockCompletion(sessionId));

        coordinator.releaseChunkUpload(sessionId);
        // Остался ещё 1 активный чанк — сборка всё ещё запрещена
        assertFalse(coordinator.tryLockCompletion(sessionId));

        coordinator.releaseChunkUpload(sessionId);
        // Все чанки завершены — теперь сборка разрешена
        assertTrue(coordinator.tryLockCompletion(sessionId));

        // Пока идёт сборка, ни новые чанки, ни дубль сборки не проходят
        assertFalse(coordinator.tryLockChunkUpload(sessionId));
        assertFalse(coordinator.tryLockCompletion(sessionId));

        coordinator.releaseCompletion(sessionId);
        assertTrue(getInternalRegistry().isEmpty(), "Мапа должна быть пустой после освобождения сессии");
    }

    @Test
    void shouldIsolateDifferentSessions() throws Exception {
        assertTrue(coordinator.tryLockCompletion("session-A"));
        assertTrue(coordinator.tryLockChunkUpload("session-B"));

        assertFalse(coordinator.tryLockChunkUpload("session-A"));
        assertFalse(coordinator.tryLockCompletion("session-B"));

        coordinator.releaseCompletion("session-A");
        coordinator.releaseChunkUpload("session-B");

        assertTrue(getInternalRegistry().isEmpty());
    }

    @Test
    void shouldReclaimDeadTombstoneEntriesCooperatively() throws Exception {
        Map<String, AtomicInteger> registry = getInternalRegistry();

        // Имитируем окно, когда поток уже перевёл счётчик в DEAD, но ещё не вызвал remove()
        registry.put("dead-for-chunk", new AtomicInteger(Integer.MIN_VALUE));
        assertTrue(coordinator.tryLockChunkUpload("dead-for-chunk"));
        coordinator.releaseChunkUpload("dead-for-chunk");

        registry.put("dead-for-completion", new AtomicInteger(Integer.MIN_VALUE));
        assertTrue(coordinator.tryLockCompletion("dead-for-completion"));
        coordinator.releaseCompletion("dead-for-completion");

        assertTrue(registry.isEmpty());
    }

    @Test
    void shouldRejectInvalidSessionIdsAndIllegalReleases() {
        assertFalse(coordinator.tryLockChunkUpload(null));
        assertFalse(coordinator.tryLockChunkUpload("   "));
        assertFalse(coordinator.tryLockCompletion(null));
        assertFalse(coordinator.tryLockCompletion(""));

        assertThrows(IllegalArgumentException.class, () -> coordinator.releaseChunkUpload(" "));
        assertThrows(IllegalArgumentException.class, () -> coordinator.releaseCompletion(null));

        // Освобождение несуществующей сессии
        assertThrows(IllegalStateException.class, () -> coordinator.releaseChunkUpload("missing"));
        assertThrows(IllegalStateException.class, () -> coordinator.releaseCompletion("missing"));

        // Двойной release чанка
        assertTrue(coordinator.tryLockChunkUpload("s1"));
        coordinator.releaseChunkUpload("s1");
        assertThrows(IllegalStateException.class, () -> coordinator.releaseChunkUpload("s1"));

        // Перекрёстный release: попытка закрыть сборку при активном чанке
        assertTrue(coordinator.tryLockChunkUpload("s2"));
        assertThrows(IllegalStateException.class, () -> coordinator.releaseCompletion("s2"));
        coordinator.releaseChunkUpload("s2");

        // Перекрёстный и двойной release при активной сборке
        assertTrue(coordinator.tryLockCompletion("s3"));
        assertThrows(IllegalStateException.class, () -> coordinator.releaseChunkUpload("s3"));
        coordinator.releaseCompletion("s3");
        assertThrows(IllegalStateException.class, () -> coordinator.releaseCompletion("s3"));
    }

    @Test
    void shouldMaintainMutualExclusionAndLeaveNoLeaksUnderHighContention() throws Exception {
        String sessionId = "hot-session";
        int chunkThreads = 8;
        int completionThreads = 4;
        int targetCompletionsPerThread = 50;
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);

        AtomicInteger activeChunks = new AtomicInteger(0);
        AtomicBoolean completing = new AtomicBoolean(false);
        AtomicBoolean stopChunks = new AtomicBoolean(false);
        AtomicInteger successfulChunks = new AtomicInteger(0);
        AtomicInteger successfulCompletions = new AtomicInteger(0);

        CountDownLatch startGun = new CountDownLatch(1);
        List<Future<?>> chunkFutures = new ArrayList<>();
        List<Future<?>> completionFutures = new ArrayList<>();

        try (ExecutorService pool = Executors.newFixedThreadPool(chunkThreads + completionThreads)) {
            for (int i = 0; i < chunkThreads; i++) {
                chunkFutures.add(pool.submit(() -> {
                    await(startGun);
                    while (!stopChunks.get() && System.nanoTime() < deadlineNanos) {
                        if (coordinator.tryLockChunkUpload(sessionId)) {
                            try {
                                activeChunks.incrementAndGet();
                                successfulChunks.incrementAndGet();
                                assertFalse(completing.get(), "Чанк зашёл во время активной сборки!");
                                Thread.onSpinWait();
                            } finally {
                                activeChunks.decrementAndGet();
                                coordinator.releaseChunkUpload(sessionId);
                            }
                        }
                        // Небольшая пауза между чанками, чтобы у сборки появлялись окна нулевой активности
                        LockSupport.parkNanos(1_000L);
                    }
                }));
            }

            for (int i = 0; i < completionThreads; i++) {
                completionFutures.add(pool.submit(() -> {
                    await(startGun);
                    int localCompletions = 0;
                    while (localCompletions < targetCompletionsPerThread && System.nanoTime() < deadlineNanos) {
                        if (coordinator.tryLockCompletion(sessionId)) {
                            try {
                                assertTrue(completing.compareAndSet(false, true), "Два потока сборки зашли одновременно!");
                                assertEquals(0, activeChunks.get(), "Сборка зашла при активных чанках!");
                                successfulCompletions.incrementAndGet();
                                localCompletions++;
                                Thread.onSpinWait();
                            } finally {
                                completing.set(false);
                                coordinator.releaseCompletion(sessionId);
                            }
                        } else {
                            Thread.onSpinWait();
                        }
                    }
                }));
            }

            startGun.countDown();

            for (Future<?> future : completionFutures) {
                future.get(10, TimeUnit.SECONDS);
            }
            stopChunks.set(true);
            for (Future<?> future : chunkFutures) {
                future.get(10, TimeUnit.SECONDS);
            }
        }

        assertTrue(successfulChunks.get() > 0, "Должны быть успешные захваты чанков");
        assertEquals(completionThreads * targetCompletionsPerThread, successfulCompletions.get(),
                "Все потоки сборки должны были выполнить целевое число захватов без голодания");
        assertEquals(0, activeChunks.get());
        assertFalse(completing.get());
        assertTrue(getInternalRegistry().isEmpty(), "Утечка памяти: в мапе остались ключи или DEAD-камни");
    }

    private void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, AtomicInteger> getInternalRegistry() throws Exception {
        Field field = UploadSessionCoordinator.class.getDeclaredField("sessionState");
        field.setAccessible(true);
        return (Map<String, AtomicInteger>) field.get(coordinator);
    }
}