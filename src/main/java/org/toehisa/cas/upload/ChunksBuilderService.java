package org.toehisa.cas.upload;

import org.toehisa.cas.upload.exception.IncompleteUploadException;
import org.toehisa.cas.upload.temp.storage.ChunkAssembler;
import org.toehisa.cas.upload.temp.storage.ChunkStorage;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

public class ChunksBuilderService {

    private static final String ASSEMBLED_FILE_NAME = "assembled_chunks";

    private final ChunkStorage chunkStorage;
    private final ChunkAssembler chunkAssembler;

    public ChunksBuilderService(ChunkStorage chunkStorage, ChunkAssembler chunkAssembler) {
        this.chunkStorage = Objects.requireNonNull(chunkStorage, "chunkStorage must not be null");
        this.chunkAssembler = Objects.requireNonNull(chunkAssembler, "chunkAssembler must not be null");
    }

    public Path buildFile(String sessionId, int totalChunks) throws IOException, IncompleteUploadException {
        List<Path> chunks = chunkStorage.getChunksBySessionId(sessionId, totalChunks);
        Path assembledFile = chunkStorage.getTotalFilePath(sessionId, ASSEMBLED_FILE_NAME);
        chunkAssembler.assemble(chunks, assembledFile);
        return assembledFile;
    }
}