package org.toehisa.cas.upload.temp.storage;


import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import static java.nio.file.StandardOpenOption.*;
import java.util.List;

public class ChunkAssembler {
    public void assemble(List<Path> chunks, Path totalFile) throws IOException {
        try (var totalChannel = FileChannel.open(totalFile, CREATE, WRITE, TRUNCATE_EXISTING)) {
            for (Path chunk : chunks) {
                try (var chunkChannel = FileChannel.open(chunk, READ)){
                    long chunkSize = chunkChannel.size();
                    long positionInChunk = 0;

                    while (positionInChunk < chunkSize) {
                        long remainingInChunk = chunkSize - positionInChunk;
                        positionInChunk += chunkChannel.transferTo(positionInChunk, remainingInChunk, totalChannel);//откуда - сколько осталось - куда
                    }
                }
            }
        }
    }
}
