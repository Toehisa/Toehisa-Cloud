package org.toehisa.cas.metadata;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.toehisa.cas.metadata.persistence.LogicalFile;
import org.toehisa.cas.metadata.persistence.LogicalFileRepository;
import org.toehisa.cas.storage.engine.StorageEngine;
import org.toehisa.cas.storage.persistence.PhysicalFile;
import org.toehisa.cas.storage.persistence.PhysicalFileRepository;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
public class MetadataService {

    public record FileDownloadInfo(String fileName, String fileType, String contentHash) {}

    private final StorageEngine storageEngine;
    private final PhysicalFileRepository physicalFileRepository;
    private final LogicalFileRepository logicalFileRepository;

    public MetadataService(
            StorageEngine storageEngine,
            PhysicalFileRepository physicalFileRepository,
            LogicalFileRepository logicalFileRepository
    ) {
        this.storageEngine = Objects.requireNonNull(storageEngine);
        this.physicalFileRepository = Objects.requireNonNull(physicalFileRepository);
        this.logicalFileRepository = Objects.requireNonNull(logicalFileRepository);
    }

    @Transactional
    public UUID registerFile(Path assembledFile, String fileName, String fileType) throws IOException {
        String hash = storageEngine.store(assembledFile);

        PhysicalFile physicalFile = physicalFileRepository.findByHash(hash)
                .orElseThrow(() -> new IllegalStateException("PhysicalFile not found for hash: " + hash));

        LogicalFile logicalFile = new LogicalFile(physicalFile, fileName, fileType);
        logicalFileRepository.save(logicalFile);
        return logicalFile.id();
    }

    @Transactional(readOnly = true)
    public Optional<FileDownloadInfo> findDownloadInfo(UUID fileId) {
        return logicalFileRepository.findById(fileId)
                .map(lf -> new FileDownloadInfo(
                        lf.logicalName(),
                        lf.fileType(),
                        lf.physicalFile().hash()
                ));
    }

    public InputStream openFileStream(String contentHash) throws IOException {
        return storageEngine.load(contentHash);
    }
}