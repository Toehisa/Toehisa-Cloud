package org.toehisa.cas.storage.persistence;

import jakarta.persistence.*;

import java.time.Instant;


@Entity
@Table(name = "physical_files")
public class PhysicalFile {

    protected PhysicalFile() {}

    public PhysicalFile(String hash, long sizeBytes, String storagePath) {
        this.hash = hash;
        this.storagePath = storagePath;
        this.sizeBytes = sizeBytes;
        this.presenceCount = 1;
        this.createdAt = Instant.now();
    }

    @Id
    @Column(name = "hash", nullable = false)
    private String hash;

    @Column(name = "size_bytes", nullable = false)
    private long sizeBytes;

    @Column(name = "storage_path", nullable = false)
    private String storagePath;

    @Column(name = "presence_count", nullable = false)
    private int presenceCount;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    public String hash() {
        return hash;
    }

    public long sizeBytes() {
        return sizeBytes;
    }

    public String storagePath() {
        return storagePath;
    }

    public int presenceCount() {
        return presenceCount;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public String getHash() {
        return hash;
    }

    public long getSizeBytes() {
        return sizeBytes;
    }

    public String getStoragePath() {
        return storagePath;
    }

    public int getPresenceCount() {
        return presenceCount;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void incrementPresenceCount() {
        if (presenceCount > Integer.MAX_VALUE - 1) {throw new IllegalStateException("presenceCount need increase from int to long");}
        presenceCount++;
    }

    public void decrementPresenceCount() {
        if (presenceCount < 1) {throw new IllegalStateException("presenceCount is already zero");}
        presenceCount--;
    }
}
