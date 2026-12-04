package org.toehisa.cas.upload.internal;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class UploadSessionCoordinator implements ChunkUploadGate, SessionCompletionGate {

    private static final int SINGLE_CHUNK = 1;
    private static final int COMPLETING = -1;
    private static final int DEAD = Integer.MIN_VALUE;

    private final ConcurrentHashMap<String, AtomicInteger> sessionState = new ConcurrentHashMap<>();

    @Override
    public boolean tryLockChunkUpload(String sessionId) {
        if (isInvalidSessionId(sessionId)) {
            return false;
        }

        while (true) {
            AtomicInteger counter = sessionState.get(sessionId);

            if (counter == null) {
                if (tryRegisterFirstChunk(sessionId)) {
                    return true;
                }
                continue;
            }

            int currentState = counter.get();

            if (isCompleting(currentState)) {
                return false;
            }

            if (isDead(currentState)) {
                removeDeadEntry(sessionId, counter);
                continue;
            }

            if (hasActiveChunks(currentState) && tryIncrementChunks(counter, currentState)) {
                return true;
            }
        }
    }

    @Override
    public void releaseChunkUpload(String sessionId) {
        if (isInvalidSessionId(sessionId)) {
            throw new IllegalArgumentException("Session ID must not be null or blank");
        }

        while (true) {
            AtomicInteger counter = sessionState.get(sessionId);

            if (counter == null) {
                throw new IllegalStateException("No active chunk upload lock found for session: " + sessionId);
            }

            int currentState = counter.get();

            if (!hasActiveChunks(currentState)) {
                throw new IllegalStateException(
                        "Cannot release chunk upload for session " + sessionId + " in state: " + currentState
                );
            }

            if (isLastActiveChunk(currentState)) {
                if (markAsDead(counter, currentState)) {
                    removeDeadEntry(sessionId, counter);
                    return;
                }
                continue;
            }

            if (tryDecrementChunks(counter, currentState)) {
                return;
            }
        }
    }

    @Override
    public boolean tryLockCompletion(String sessionId) {
        if (isInvalidSessionId(sessionId)) {
            return false;
        }

        while (true) {
            AtomicInteger counter = sessionState.get(sessionId);

            if (counter == null) {
                if (tryRegisterCompletion(sessionId)) {
                    return true;
                }
                continue;
            }

            int currentState = counter.get();

            if (isDead(currentState)) {
                removeDeadEntry(sessionId, counter);
                continue;
            }

            return false;
        }
    }

    @Override
    public void releaseCompletion(String sessionId) {
        if (isInvalidSessionId(sessionId)) {
            throw new IllegalArgumentException("Session ID must not be null or blank");
        }

        AtomicInteger counter = sessionState.get(sessionId);
        if (counter == null || !isCompleting(counter.get())) {
            throw new IllegalStateException("No active completion lock found for session: " + sessionId);
        }

        if (!markAsDead(counter, COMPLETING)) {
            throw new IllegalStateException("Completion lock was concurrently altered for session: " + sessionId);
        }

        removeDeadEntry(sessionId, counter);
    }

    private boolean isInvalidSessionId(String sessionId) {
        return sessionId == null || sessionId.isBlank();
    }

    private boolean tryRegisterFirstChunk(String sessionId) {
        return sessionState.putIfAbsent(sessionId, new AtomicInteger(SINGLE_CHUNK)) == null;
    }

    private boolean tryRegisterCompletion(String sessionId) {
        return sessionState.putIfAbsent(sessionId, new AtomicInteger(COMPLETING)) == null;
    }

    private boolean isLastActiveChunk(int state) {
        return state == SINGLE_CHUNK;
    }

    private boolean isCompleting(int state) {
        return state == COMPLETING;
    }

    private boolean isDead(int state) {
        return state == DEAD;
    }

    private boolean hasActiveChunks(int state) {
        return state > 0;
    }

    private boolean tryIncrementChunks(AtomicInteger counter, int expectedState) {
        return counter.compareAndSet(expectedState, expectedState + 1);
    }

    private boolean tryDecrementChunks(AtomicInteger counter, int expectedState) {
        return counter.compareAndSet(expectedState, expectedState - 1);
    }

    private boolean markAsDead(AtomicInteger counter, int expectedState) {
        return counter.compareAndSet(expectedState, DEAD);
    }

    private void removeDeadEntry(String sessionId, AtomicInteger deadCounter) {
        sessionState.remove(sessionId, deadCounter);
    }
}