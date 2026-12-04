package org.toehisa.cas.storage.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

public interface PhysicalFileRepository extends JpaRepository<PhysicalFile, String> {

    Optional<PhysicalFile> findByHash(String hash);

    @Modifying
    @Query(value = """
            INSERT INTO physical_files (hash, size_bytes, storage_path, presence_count, created_at)
            VALUES (:hash, :sizeBytes, :storagePath, :presenceCount, :createdAt)
            ON CONFLICT (hash)
            DO UPDATE SET presence_count = physical_files.presence_count + 1
            """, nativeQuery = true)
    void upsertAndIncrement(
            @Param("hash") String hash,
            @Param("sizeBytes") long sizeBytes,
            @Param("storagePath") String storagePath,
            @Param("presenceCount") int presenceCount,
            @Param("createdAt") Instant createdAt
    );

    default void saveOrIncrementPresence(PhysicalFile file) {
        Objects.requireNonNull(file, "file must not be null");
        Objects.requireNonNull(file.hash(), "file hash must not be null");
        Objects.requireNonNull(file.storagePath(), "file storagePath must not be null");
        Objects.requireNonNull(file.createdAt(), "file createdAt must not be null");

        upsertAndIncrement(
                file.hash(),
                file.sizeBytes(),
                file.storagePath(),
                file.presenceCount(),
                file.createdAt()
        );
    }
}