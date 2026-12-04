package org.toehisa.cas.infrastructure.persistence.web.controller;

import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;
import org.toehisa.cas.metadata.MetadataService;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.NoSuchFileException;
import java.util.UUID;

@RestController
public class DownloadController {

    private static final int STREAM_BUFFER_SIZE = 64 * 1024;

    private final MetadataService metadataService;

    public DownloadController(MetadataService metadataService) {
        this.metadataService = metadataService;
    }

    @GetMapping("/files/{rawId}")
    public ResponseEntity<StreamingResponseBody> downloadFile(
            @PathVariable String rawId,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch,
            HttpServletResponse resp
    ) throws IOException {
        UUID fileId;
        try {
            fileId = UUID.fromString(rawId);
        } catch (IllegalArgumentException e) {
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing or malformed UUID in path");
            return null;
        }

        var infoOpt = metadataService.findDownloadInfo(fileId);
        if (infoOpt.isEmpty()) {
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "File not found");
            return null;
        }

        var info = infoOpt.get();
        String etag = "\"" + info.contentHash() + "\"";

        if (etag.equals(ifNoneMatch)) {
            return ResponseEntity.status(HttpStatus.NOT_MODIFIED)
                    .header(HttpHeaders.ETAG, etag)
                    .header(HttpHeaders.CACHE_CONTROL, "private, no-cache")
                    .build();
        }

        InputStream fileStream;
        try {
            fileStream = metadataService.openFileStream(info.contentHash());
        } catch (NoSuchFileException e) {
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "Blob not found in storage");
            return null;
        }

        String contentType = (info.fileType() != null && !info.fileType().isBlank())
                ? info.fileType()
                : MediaType.APPLICATION_OCTET_STREAM_VALUE;

        StreamingResponseBody body = outputStream -> {
            try (InputStream in = fileStream) {
                byte[] buffer = new byte[STREAM_BUFFER_SIZE];
                int bytesRead;
                while ((bytesRead = in.read(buffer)) != -1) {
                    outputStream.write(buffer, 0, bytesRead);
                }
            }
        };

        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType(contentType))
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + sanitizeFileName(info.fileName()) + "\"")
                .header("X-Content-Type-Options", "nosniff")
                .header(HttpHeaders.ETAG, etag)
                .header(HttpHeaders.CACHE_CONTROL, "private, no-cache")
                .body(body);
    }

    private static String sanitizeFileName(String fileName) {
        return fileName.replaceAll("[\\r\\n\"]", "_");
    }
}