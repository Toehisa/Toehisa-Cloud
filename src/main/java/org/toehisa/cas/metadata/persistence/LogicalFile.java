package org.toehisa.cas.metadata.persistence;

import jakarta.persistence.*;
import org.toehisa.cas.storage.persistence.PhysicalFile;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "logical_files")
public class LogicalFile {
    protected LogicalFile() {}

    public LogicalFile(PhysicalFile physicalFile, String logicalName, String fileType) {
        this.physicalFile = physicalFile;
        this.logicalName = logicalName;
        this.fileType = fileType;
        this.uploadedAt = Instant.now();
    }

    @GeneratedValue(strategy = GenerationType.UUID)
    @Id
    private UUID id;
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "physical_file", nullable = false)
    private PhysicalFile physicalFile;
    @Column(name = "logical_name", nullable = false)
    private String logicalName;
    @Column(name = "file_type", nullable = true)
    private String fileType;
    @Column(name = "uploaded_at", nullable = false, updatable = false)
    private Instant uploadedAt;


    public Instant uploadedAt() {
        return uploadedAt;
    }

    public PhysicalFile physicalFile() {
        return physicalFile;
    }

    public String fileType() {
        return fileType;
    }

    public String logicalName() {
        return logicalName;
    }

    public UUID id() {
        return id;
    }
}
