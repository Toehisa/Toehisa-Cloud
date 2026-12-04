package org.toehisa.cas.storage.engine;

import java.io.InputStream;

import java.io.IOException;
import java.nio.file.Path;

public interface StorageEngine {
    /**
     * Проверяет, существует ли уже файл с таким хешем в хранилище.
     * Необходим для дедупликации на уровне бизнес-логики.
     */
    boolean contains(String hash);

    /**
     * Фиксирует готовый файл в хранилище.
     *
     * @param assembledTempFile путь к временному файлу, который уже склеен Сборщиком.
     */
    String store(Path assembledTempFile) throws IOException;

    /**
     * Возвращает поток байтов файла по его хешу для отдачи клиенту.
     *
     * @param hash хеш запрашиваемого файла.
     * @return поток байтов (InputStream), чтобы Spring мог отправить его по сети.
     */
    InputStream load(String hash) throws IOException;

}
