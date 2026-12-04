package org.toehisa.cas.infrastructure.persistence.web.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.toehisa.cas.upload.internal.ChunkUploadGate;
import org.toehisa.cas.upload.temp.storage.ChunkDataTransfer;
import org.toehisa.cas.upload.temp.storage.ChunkStorage;

import java.io.IOException;
import java.io.InputStream;

@RestController
@RequestMapping("/upload")
public class ChunkReceiverController {

    private final ChunkStorage chunkStorage;
    private final ChunkUploadGate chunkUploadGate;

    public ChunkReceiverController(ChunkStorage chunkStorage, ChunkUploadGate chunkUploadGate) {
        this.chunkStorage = chunkStorage;
        this.chunkUploadGate = chunkUploadGate;
    }

    @PostMapping
    public ResponseEntity<String> receiveChunk(
            @RequestHeader("X-Session-Id") String sessionId,
            @RequestHeader("X-Chunk-Number") int chunkNumber,
            InputStream body
    ) throws IOException {
        if (sessionId.isBlank() || chunkNumber < 0) {
            return ResponseEntity.badRequest().body("Invalid session id or chunk number");
        }

        if (!chunkUploadGate.tryLockChunkUpload(sessionId)) {
            return ResponseEntity.status(HttpStatus.CONFLICT).build();
        }

        try {
            byte[] data = body.readAllBytes();
            chunkStorage.store(new ChunkDataTransfer(sessionId, chunkNumber, data));
            return ResponseEntity.ok("chunk " + chunkNumber + " saved");
        } finally {
            chunkUploadGate.releaseChunkUpload(sessionId);
        }
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<String> handleBadRequest(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(e.getMessage());
    }
}