package org.toehisa.cas.infrastructure.config;

import jakarta.annotation.PostConstruct;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.toehisa.cas.storage.configuration.CASConfiguration;
import org.toehisa.cas.storage.engine.CASEngine;
import org.toehisa.cas.storage.internal.FileHasher;
import org.toehisa.cas.storage.internal.FileSharder;
import org.toehisa.cas.storage.persistence.PhysicalFileRepository;
import org.toehisa.cas.upload.ChunksBuilderService;
import org.toehisa.cas.upload.internal.UploadSessionCoordinator;
import org.toehisa.cas.upload.temp.storage.ChunkAssembler;
import org.toehisa.cas.upload.temp.storage.ChunkStorage;

import java.io.IOException;
import java.security.Security;

@Configuration
@EnableConfigurationProperties(CasStorageProperties.class)
public class CasCoreConfig {

    @PostConstruct
    void registerBouncyCastle() {
        if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
            Security.addProvider(new BouncyCastleProvider());
        }
    }

    @Bean
    public CASConfiguration casConfiguration(CasStorageProperties props) {
        return new CASConfiguration(
                props.root().toAbsolutePath().normalize(),
                props.hashAlgorithm(),
                props.maxFileSizeGb(),
                props.chunkSizeMb()
        );
    }

    @Bean
    public FileHasher fileHasher(CASConfiguration configuration) {
        return new FileHasher(configuration);
    }

    @Bean
    public FileSharder fileSharder(CasStorageProperties props) {
        return new FileSharder(props.shardDepth(), props.shardLength());
    }

    @Bean
    public CASEngine casEngine(
            CASConfiguration configuration,
            FileSharder sharder,
            FileHasher hasher,
            PhysicalFileRepository repository
    ) throws IOException {
        return new CASEngine(configuration, sharder, hasher, repository);
    }

    @Bean
    public ChunkStorage chunkStorage(CASConfiguration configuration) {
        return new ChunkStorage(configuration);
    }

    @Bean
    public ChunkAssembler chunkAssembler() {
        return new ChunkAssembler();
    }

    @Bean
    public ChunksBuilderService chunksBuilderService(ChunkStorage storage, ChunkAssembler assembler) {
        return new ChunksBuilderService(storage, assembler);
    }

    @Bean
    public UploadSessionCoordinator uploadSessionCoordinator() {
        return new UploadSessionCoordinator();
    }
}