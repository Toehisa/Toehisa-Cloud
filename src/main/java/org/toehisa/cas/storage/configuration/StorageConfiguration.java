package org.toehisa.cas.storage.configuration;

import java.nio.file.Path;

public class StorageConfiguration {
    protected final Path rootPath;

    StorageConfiguration(Path rootPath) {
        this.rootPath = rootPath.toAbsolutePath().normalize();
    }

    public Path rootPath() {
        return rootPath;
    }
}
