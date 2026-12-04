package org.toehisa.cas.upload.temp.storage;

import org.toehisa.cas.storage.configuration.CASConfiguration;
import org.toehisa.cas.storage.internal.RecursiveDeleteVisitor;
import org.toehisa.cas.upload.exception.IncompleteUploadException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Хранилище временный чанков загружаемого файла в зоне {@code staging}.
 * Позволяет возобновлять загрузку при обрыве соединения без повторной отправки уже принятых фрагментов.
 */
public class ChunkStorage {
    private static final String CHUNK_PREFIX = "chunk_";
    private static final RecursiveDeleteVisitor VISITOR = new RecursiveDeleteVisitor();

    private final CASConfiguration configuration;
    private final Path stagingPath;

    public ChunkStorage(CASConfiguration configuration) {
        this.configuration = Objects.requireNonNull(configuration, "configuration must not be null");
        this.stagingPath = configuration.stagingPath();
    }


    public void store(ChunkDataTransfer container) throws IOException {
        Objects.requireNonNull(container, "container must not be null");
        if (container.chunkNumber() < 0 || container.chunkNumber() >= configuration.maxChunks()) {
            throw new IllegalArgumentException("Invalid chunk number: " + container.chunkNumber());
        }

        Path sessionFolder = resolveSafeSessionDir(container.sessionId());
        Files.createDirectories(sessionFolder);

        Path chunkFile = sessionFolder.resolve(CHUNK_PREFIX + container.chunkNumber());
        Files.write(chunkFile, container.data());
    }

    public List<Path> getChunksBySessionId(String sessionId, int totalChunks) throws IOException {
        validateTotalChunks(sessionId, totalChunks);

        Path sessionFolder = resolveSafeSessionDir(sessionId);
        List<Path> chunks = new ArrayList<>(totalChunks);

        for (int i = 0; i < totalChunks; i++) {
            Path chunk = sessionFolder.resolve(CHUNK_PREFIX + i);

            if (!Files.isRegularFile(chunk, LinkOption.NOFOLLOW_LINKS)) {
                throw new IncompleteUploadException("Missing chunk #" + i + " for session " + sessionId);
            }

            chunks.addLast(chunk);
        }

        return Collections.unmodifiableList(chunks);
    }

    public void deleteSession(String sessionId) throws IOException {
        Path sessionDir = resolveSafeSessionDir(sessionId);
        if (Files.notExists(sessionDir)) return;
        Files.walkFileTree(sessionDir, VISITOR);
    }

    public Path getTotalFilePath(String sessionId, String fileName) {
        if (fileName == null || fileName.isBlank()) {
            throw new IllegalArgumentException("fileName must not be null or blank");
        }
        Path sessionDir = resolveSafeSessionDir(sessionId);
        Path totalFile = sessionDir.resolve(fileName).normalize();
        if (!totalFile.startsWith(sessionDir) || totalFile.equals(sessionDir)) {
            throw new SecurityException("Resolved file path escapes session directory: " + fileName);
        }
        return totalFile;
    }

    private Path resolveSafeSessionDir(String sessionId) {
        if (sessionId == null || sessionId.isBlank()) {
            throw new IllegalArgumentException("Session ID must not be null or blank");
        }
        Path sessionDir = stagingPath.resolve(sessionId).toAbsolutePath().normalize();
        if (sessionDir.equals(stagingPath) || !sessionDir.startsWith(stagingPath)) {
            throw new SecurityException("Session path escapes staging root: " + sessionId);
        }
        return sessionDir;
    }

    private void validateTotalChunks(String sessionId, int totalChunks) {
        if (totalChunks > configuration.maxChunks()) {
            throw new IllegalArgumentException("totalChunks exceeds limit in session: " + sessionId);
        }
        if (totalChunks <= 0) {
            throw new IllegalArgumentException("totalChunks must be positive in session: " + sessionId);
        }
    }
}