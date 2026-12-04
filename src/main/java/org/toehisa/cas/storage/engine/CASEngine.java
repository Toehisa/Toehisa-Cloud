package org.toehisa.cas.storage.engine;

import org.springframework.transaction.annotation.Transactional;
import org.toehisa.cas.storage.configuration.CASConfiguration;
import org.toehisa.cas.storage.internal.FileHasher;
import org.toehisa.cas.storage.internal.FileSharder;
import org.toehisa.cas.storage.persistence.PhysicalFile;
import org.toehisa.cas.storage.persistence.PhysicalFileRepository;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Objects;
import java.util.regex.Pattern;

public class CASEngine implements StorageEngine {
    private static final Pattern HEX_PATTERN = Pattern.compile("^[0-9a-f]+$");

    private final Path blobsPath;
    private final FileSharder sharder;
    private final FileHasher hasher;
    private final PhysicalFileRepository repository;

    public CASEngine(CASConfiguration configuration, FileSharder sharder, FileHasher hasher, PhysicalFileRepository repository) throws IOException {
        Objects.requireNonNull(configuration, "configuration must not be null");
        this.blobsPath = configuration.blobsPath();
        Path stagingPath = configuration.stagingPath();

        Files.createDirectories(this.blobsPath);
        Files.createDirectories(stagingPath);
        if (!Files.getFileStore(stagingPath).equals(Files.getFileStore(this.blobsPath))) {
            throw new IllegalArgumentException("stagingPath and blobsPath must reside on the same filesystem for atomic hard-linking");
        }

        this.sharder = Objects.requireNonNull(sharder, "sharder must not be null");
        this.hasher = Objects.requireNonNull(hasher, "hasher must not be null");
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
    }

    @Override
    public boolean contains(String hash) {
        Path finalPath = resolveSafePath(hash);
        return isFilePresent(finalPath);
    }

    @Override
    public InputStream load(String hash) throws IOException {
        Path shardedPath = resolveSafePath(hash);
        return Files.newInputStream(shardedPath);
    }

    @Override
    @Transactional
    public String store(Path tempFile) throws IOException {
        Objects.requireNonNull(tempFile, "tempFile must not be null");
        String hash = hasher.hash(tempFile);
        Path shardedPath = resolveSafePath(hash);
        Path blobPath = getBlobsPath(shardedPath, tempFile);
        long blobSize = Files.size(blobPath);

        PhysicalFile blob = new PhysicalFile(hash, blobSize, blobPath.toString());
        repository.saveOrIncrementPresence(blob);

        return hash;
    }

    private Path getBlobsPath(Path shardedPath, Path tempFile) throws IOException {
        if (isFilePresent(shardedPath)) {
            Files.deleteIfExists(tempFile);
            return shardedPath;
        } else {
            Files.createDirectories(shardedPath.getParent());
            return Objects.requireNonNull(linkAndCleanup(tempFile, shardedPath));
        }
    }

    private Path resolveSafePath(String hash) {
        validateHash(hash);
        Path resolved = sharder.resolve(blobsPath, hash).normalize();
        if (!resolved.startsWith(blobsPath)) {
            throw new SecurityException("Resolved path escapes blobs storage root");
        }
        return resolved;
    }

    private void validateHash(String hash) {
        if (hash == null
                || hash.length() < sharder.minRequiredHashLength()
                || !HEX_PATTERN.matcher(hash).matches()) {
            throw new IllegalArgumentException("Invalid hash format");
        }
    }

    private boolean isFilePresent(Path path) {
        return Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS);
    }

    private Path linkAndCleanup(Path tempFile, Path shardedPath) throws IOException {
        try {
            return Files.createLink(shardedPath, tempFile);
        } catch (FileAlreadyExistsException ignored) {
            // Другой поток успел сохранить идентичный файл раньше
        } finally {
            Files.deleteIfExists(tempFile);
        }

        return shardedPath;
    }
}