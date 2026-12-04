package org.toehisa.cas.upload.temp.storage;

public record ChunkDataTransfer(String sessionId, int chunkNumber, byte[] data) {}
