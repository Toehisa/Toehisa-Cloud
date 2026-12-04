package org.toehisa.cas.infrastructure.persistence.web.internal;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Optional;
import java.util.regex.Pattern;


/**
 * Валидатор и парсер HTTP-заголовков для входящих запросов загрузки чанков.
 * <p>
 * Реализует принцип fail-fast на границе доверия (Trust Boundary), выполняя следующие задачи:
 * <ul>
 *   <li>Проверяет формат и длину {@code X-Session-Id} по белому списку символов для защиты от Path Traversal.</li>
 *   <li>Контролирует наличие заголовка {@code X-Chunk-Number} и корректность его преобразования в целое число.</li>
 *   <li>Гарантирует, что порядковый номер чанка не является отрицательным ({@code >= 0}).</li>
 *   <li>Автоматически отправляет HTTP-ответ {@code 400 Bad Request} с описанием причины при провале любой проверки.</li>
 *   <li>Возвращает иммутабельный {@link ValidatedChunkHeaders} внутри {@link Optional} при успешной валидации.</li>
 * </ul>
 */
public class ChunkReceiverRequestValidator {
    private static final Pattern SESSION_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9_-]{1,64}$");

    public record ValidatedChunkHeaders(String sessionId, int chunkNumber) {}

    public static Optional<ValidatedChunkHeaders> validateAndGetOptional(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String sessionId = req.getHeader("X-Session-Id");
        String rawChunkNumber = req.getHeader("X-Chunk-Number");
        IntTransferBox parsedChunk = new IntTransferBox();

        if (!validSessionId(sessionId, resp)) return Optional.empty();
        if (!validChunkPresence(rawChunkNumber, resp)) return Optional.empty();
        if (!validChunkNumber(rawChunkNumber, parsedChunk, resp)) return Optional.empty();

        return Optional.of(new ValidatedChunkHeaders(sessionId, parsedChunk.getVal()));
    }

    private static boolean validSessionId(String sessionId, HttpServletResponse resp) throws IOException {
        if (sessionId == null || !SESSION_ID_PATTERN.matcher(sessionId).matches()) {
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid or missing X-Session-Id");
            return false;
        }
        return true;
    }

    private static boolean validChunkPresence(String rawChunkNumber, HttpServletResponse resp) throws IOException {
        if (rawChunkNumber == null || rawChunkNumber.isBlank()) {
            isNullChunkResponse(resp);
            return false;
        }
        return true;
    }

    private static boolean validChunkNumber(String rawChunkNumber, IntTransferBox out, HttpServletResponse resp) throws IOException {
        int chunkNumber;
        try {
            chunkNumber = Integer.parseInt(rawChunkNumber.trim());
        } catch (NumberFormatException e) {
            invalidChunkFormatResponse(resp);
            return false;
        }

        if (chunkNumber < 0) {
            outOfBoundChunkResponse(resp);
            return false;
        }

        out.setVal(chunkNumber);
        return true;
    }

    private static void invalidChunkFormatResponse(HttpServletResponse resp) throws IOException {
        resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "X-Chunk-Number must be an integer");
    }

    private static void outOfBoundChunkResponse(HttpServletResponse resp) throws IOException {
        resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "X-Chunk-Number must be >= 0");
    }

    private static void isNullChunkResponse(HttpServletResponse resp) throws IOException {
        resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing X-Chunk-Number");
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
