package org.toehisa.cas.storage.configuration;

import java.nio.file.Path;

public class CASConfiguration extends StorageConfiguration {
    private static final long BYTES_IN_MB = 1024L * 1024L;

    private final Path blobsPath;
    private final Path stagingPath;
    private final String hashAlgorithm;
    private final int maxFileSizeGb;
    private final int chunkSizeMb;
    private final int maxChunks;

    public CASConfiguration(Path rootPath, String hashAlgorithm, int maxFileSizeGb, int chunkSizeMb) {
        super(rootPath.toAbsolutePath().normalize());

        this.blobsPath = rootPath.resolve("blobs");
        this.stagingPath = rootPath.resolve("staging");
        this.hashAlgorithm = hashAlgorithm.trim();
        this.maxFileSizeGb = maxFileSizeGb;
        this.chunkSizeMb = chunkSizeMb;
        this.maxChunks = Math.toIntExact(Math.ceilDiv(maxFileSizeGb * 1024L, chunkSizeMb));

    }


    public Path blobsPath() {
        return blobsPath;
    }

    public Path stagingPath() {
        return stagingPath;
    }

    public String hashAlgorithm() {
        return hashAlgorithm;
    }

    public int maxFileSizeGb() {
        return maxFileSizeGb;
    }

    public int chunkSizeMb() {
        return chunkSizeMb;
    }

    public long chunkSizeBytes() {
        return chunkSizeMb * BYTES_IN_MB;
    }

    public int maxChunks() {
        return maxChunks;
    }
}