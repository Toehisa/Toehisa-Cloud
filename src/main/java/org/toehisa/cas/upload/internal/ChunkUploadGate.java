package org.toehisa.cas.upload.internal;


public interface ChunkUploadGate {

    /**
     * Атомарно захватывает слот для параллельной загрузки чанка в рамках сессии.
     *
     * @param sessionId идентификатор сессии загрузки
     * @return true, если загрузка чанка разрешена;
     *         false, если сессия уже перешла в фазу сборки или sessionId некорректен
     */
    boolean tryLockChunkUpload(String sessionId);

    /**
     * Освобождает слот загрузки чанка.
     * Вызывается ТОЛЬКО в блоке finally потоком, для которого tryLockChunkUpload вернул true.
     *
     * @param sessionId идентификатор сессии загрузки
     */
    void releaseChunkUpload(String sessionId);
}
