package org.toehisa.cas.metadata.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface LogicalFileRepository extends JpaRepository<LogicalFile, UUID> {

    List<LogicalFile> findByPhysicalFileHash(String hash);
}