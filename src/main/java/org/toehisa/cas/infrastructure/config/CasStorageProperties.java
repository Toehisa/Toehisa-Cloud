package org.toehisa.cas.infrastructure.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.file.Path;

@ConfigurationProperties(prefix = "cas.storage")
public record CasStorageProperties(
        Path root,
        String hashAlgorithm,
        int maxFileSizeGb,
        int chunkSizeMb,
        int shardDepth,
        int shardLength
) {
}