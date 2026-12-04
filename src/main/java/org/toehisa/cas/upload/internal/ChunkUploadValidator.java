package org.toehisa.cas.upload.internal;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Optional;
import java.util.regex.Pattern;

public class ChunkUploadValidator {
    private static final Pattern SESSION_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9_-]{1,64}$");

    public record ValidatedChunkHeaders(String sessionId, int totalChunks, String fileName, String fileType) {}

    public static Optional<ValidatedChunkHeaders> validateAndGetOptional(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String sessionId = req.getHeader("X-Session-Id");
        String rawTotalChunks = req.getHeader("X-Total-Chunks");
        String fileName = req.getHeader("X-File-Name");
        String rawFileType = req.getHeader("X-File-Type");
        IntTransferBox parsedTotalChunks = new IntTransferBox();

        if (!validSessionId(sessionId, resp)) return Optional.empty();
        if (!validTotalChunksPresence(rawTotalChunks, resp)) return Optional.empty();
        if (!validTotalChunksNumber(rawTotalChunks, parsedTotalChunks, resp)) return Optional.empty();
        if (!validFileName(fileName, resp)) return Optional.empty();

        return Optional.of(new ValidatedChunkHeaders(
                sessionId.trim(),
                parsedTotalChunks.getVal(),
                fileName.trim(),
                normalizeFileType(rawFileType)
        ));
    }

    private static String normalizeFileType(String rawFileType) {
        return (rawFileType == null || rawFileType.isBlank()) ? null : rawFileType.trim();
    }

    private static boolean validSessionId(String sessionId, HttpServletResponse resp) throws IOException {
        if (sessionId == null || !SESSION_ID_PATTERN.matcher(sessionId.trim()).matches()) {
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid or missing X-Session-Id");
            return false;
        }
        return true;
    }

    private static boolean validTotalChunksPresence(String rawTotalChunks, HttpServletResponse resp) throws IOException {
        if (rawTotalChunks == null || rawTotalChunks.isBlank()) {
            missingTotalChunksResponse(resp);
            return false;
        }
        return true;
    }

    private static boolean validTotalChunksNumber(String rawTotalChunks, IntTransferBox out, HttpServletResponse resp) throws IOException {
        int totalChunks;
        try {
            totalChunks = Integer.parseInt(rawTotalChunks.trim());
        } catch (NumberFormatException e) {
            invalidTotalChunksFormatResponse(resp);
            return false;
        }

        if (totalChunks < 1) {
            outOfBoundTotalChunksResponse(resp);
            return false;
        }

        out.setVal(totalChunks);
        return true;
    }

    private static boolean validFileName(String fileName, HttpServletResponse resp) throws IOException {
        if (fileName == null || fileName.isBlank()) {
            missingFileNameResponse(resp);
            return false;
        }
        return true;
    }

    private static void invalidTotalChunksFormatResponse(HttpServletResponse resp) throws IOException {
        resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "X-Total-Chunks must be an integer");
    }

    private static void outOfBoundTotalChunksResponse(HttpServletResponse resp) throws IOException {
        resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "X-Total-Chunks must be >= 1");
    }

    private static void missingTotalChunksResponse(HttpServletResponse resp) throws IOException {
        resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing X-Total-Chunks");
    }

    private static void missingFileNameResponse(HttpServletResponse resp) throws IOException {
        resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing or blank X-File-Name");
    }

    private static class IntTransferBox {
        private int val;

        public int getVal() {
            return val;
        }

        public void setVal(int val) {
            this.val = val;
        }
    }
}