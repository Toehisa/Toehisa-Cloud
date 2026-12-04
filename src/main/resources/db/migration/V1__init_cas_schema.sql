CREATE TABLE physical_files (
    hash VARCHAR(255) PRIMARY KEY,
    storage_path VARCHAR(255) NOT NULL,
    size_bytes BIGINT NOT NULL,
    presence_count INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT chk_size_bytes_non_negative CHECK (size_bytes >= 0),
    CONSTRAINT chk_presence_count_non_negative CHECK (presence_count >= 0)
);

CREATE TABLE logical_files (
    id UUID PRIMARY KEY,
    physical_file VARCHAR(255) NOT NULL,
    logical_name VARCHAR(255) NOT NULL,
    file_type VARCHAR(255),
    uploaded_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT fk_logical_files_physical_file
        FOREIGN KEY (physical_file)
        REFERENCES physical_files (hash)
        ON DELETE RESTRICT
);

CREATE INDEX idx_logical_files_physical_file ON logical_files (physical_file);