package org.toehisa.cas.storage.internal;

import org.toehisa.cas.storage.configuration.CASConfiguration;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;


public class FileHasher {
    private static final int BUFFER_SIZE = 64 * 1024;

    private final CASConfiguration configuration;

    public FileHasher(CASConfiguration configuration) {
        this.configuration = configuration;
    }

    public String hash(Path filePath) throws IOException {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance(configuration.hashAlgorithm());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Unsupported hash algorithm: " + configuration.hashAlgorithm(), e);
        }

        try (FileChannel channel = FileChannel.open(filePath, StandardOpenOption.READ)) {
            ByteBuffer buffer = ByteBuffer.allocate(BUFFER_SIZE);

            //Суть алгоритма в расчете хеша по байтам.
            while (channel.read(buffer) != -1) {
                buffer.flip();          //Чтение(костыль)
                digest.update(buffer);  //Вот тут у нас и происходит расчет хеша для куска байтов
                buffer.clear();         //Запись(костыль)
            }
        }

        return HexFormat.of().formatHex(digest.digest());
    }
}
