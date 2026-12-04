package org.toehisa.cas.infrastructure.persistence.web.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.toehisa.cas.metadata.MetadataService;
import org.toehisa.cas.upload.ChunksBuilderService;
import org.toehisa.cas.upload.exception.IncompleteUploadException;
import org.toehisa.cas.upload.internal.SessionCompletionGate;
import org.toehisa.cas.upload.temp.storage.ChunkStorage;

import java.io.IOException;
import java.nio.file.Path;
import java.util.UUID;

@RestController
@RequestMapping("/upload/complete")
public class CompleteUploadController {

    private final ChunkStorage chunkStorage;
    private final MetadataService metadataService;
    private final ChunksBuilderService chunkBuilderService;
    private final SessionCompletionGate completionGate;

    public CompleteUploadController(
            ChunkStorage chunkStorage,
            MetadataService metadataService,
            ChunksBuilderService chunkBuilderService,
            SessionCompletionGate completionGate
    ) {
        this.chunkStorage = chunkStorage;
        this.metadataService = metadataService;
        this.chunkBuilderService = chunkBuilderService;
        this.completionGate = completionGate;
    }

    @PostMapping
    public ResponseEntity<String> completeUpload(
            @RequestHeader("X-Session-Id") String sessionId,
            @RequestHeader("X-Total-Chunks") int totalChunks,
            @RequestHeader("X-File-Name") String fileName,
            @RequestHeader(value = "X-File-Type", defaultValue = "application/octet-stream") String fileType
    ) throws IOException {
        if (sessionId.isBlank() || fileName.isBlank() || totalChunks <= 0) {
            return ResponseEntity.badRequest()
                    .contentType(MediaType.TEXT_PLAIN)
                    .body("Invalid upload completion headers");
        }

        if (!completionGate.tryLockCompletion(sessionId)) {
            return ResponseEntity.status(HttpStatus.CONFLICT).build();
        }

        try {
            Path assembledFile = chunkBuilderService.buildFile(sessionId, totalChunks);
            UUID fileId = metadataService.registerFile(assembledFile, fileName, fileType);
            chunkStorage.deleteSession(sessionId);

            return ResponseEntity.status(HttpStatus.CREATED)
                    .contentType(MediaType.TEXT_PLAIN)
                    .body(fileId.toString());
        } finally {
            completionGate.releaseCompletion(sessionId);
        }
    }

    @ExceptionHandler({IncompleteUploadException.class, IllegalArgumentException.class})
    public ResponseEntity<String> handleBadRequest(RuntimeException e) {
        return ResponseEntity.badRequest()
                .contentType(MediaType.TEXT_PLAIN)
                .body(e.getMessage());
    }
}