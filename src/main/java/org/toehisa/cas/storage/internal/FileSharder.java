package org.toehisa.cas.storage.internal;

import java.io.File;
import java.nio.file.Path;

public class FileSharder {
    protected final int levels;
    protected final int charsPerLevel;

    public FileSharder(int levels, int charsPerLevel) {
        onIllegalShardException(levels, charsPerLevel);
        this.levels = levels;
        this.charsPerLevel = charsPerLevel;
    }

    /**
    * @param rootStorage root путь
    * @param hash вычисленный хэш файла
    * */
    public Path resolve(Path rootStorage, String hash) {
        // Длина всех папок + слэши на каждый уровень + длина самого хеша.
        int exactLength = levels * (charsPerLevel + 1) + hash.length();

        // Создаем Builder без единой лишней аллокации памяти при расширении
        StringBuilder builder = new StringBuilder(exactLength);

        for (int i = 0; i < levels; i++) {
            int start = i * charsPerLevel;
            // Прямое копирование куска памяти из hash в буфер без создания новых объектов String
            builder.append(hash, start, start + charsPerLevel);
            builder.append(File.separatorChar); // добавляем системный слэш
        }

        // Приклеиваем имя файла
        builder.append(hash);

        // Конкатенация рута и sharded пути
        return rootStorage.resolve(builder.toString());
    }

    public int minRequiredHashLength() {
        return levels * charsPerLevel;
    }

    private void onIllegalShardException(int levels, int charsPerLevel) {
        if (levels < 0 || charsPerLevel <= 0) {
            throw new IllegalArgumentException("Некорректные параметры шардирования");
        }
    }
}
