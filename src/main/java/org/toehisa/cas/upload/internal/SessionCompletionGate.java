package org.toehisa.cas.upload.internal;

public interface SessionCompletionGate {

    /**
     * Атомарно захватывает эксклюзивную блокировку на финальную сборку сессии.
     * Успешно выполняется только при отсутствии активных загрузок чанков
     * и если сборка ещё не запущена другим потоком.
     *
     * @param sessionId идентификатор сессии загрузки
     * @return true, если эксклюзивная блокировка на сборку получена;
     *         false, если по сессии ещё грузятся чанки или сборка уже идёт
     */
    boolean tryLockCompletion(String sessionId);

    /**
     * Освобождает сессию после завершения сборки (успешного или аварийного).
     * Вызывается ТОЛЬКО в блоке finally потоком, для которого tryLockCompletion вернул true.
     *
     * @param sessionId идентификатор сессии загрузки
     */
    void releaseCompletion(String sessionId);
}
