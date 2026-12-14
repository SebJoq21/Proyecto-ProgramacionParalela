package lsdfs.storage;

import lsdfs.model.FieldSchema;
import lsdfs.model.Record;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * Gestiona el archivo binario DATA (registros.bin) utilizando java.nio.channels.FileChannel.
 * Soporta acceso directo O(1) por offset sin bloqueos compartidos de puntero de archivo.
 */
public class DataFileManager {

    private final Path dataFilePath;

    public DataFileManager(Path dataFilePath) {
        this.dataFilePath = dataFilePath;
    }

    public Path getDataFilePath() {
        return dataFilePath;
    }

    public boolean exists() {
        return Files.exists(dataFilePath);
    }

    public long getFileSize() throws IOException {
        if (!Files.exists(dataFilePath)) {
            return 0L;
        }
        return Files.size(dataFilePath);
    }

    /**
     * Lee un registro individual en O(1) dado su desplazamiento exacto en bytes (offset).
     * Seguro para llamadas concurrentes desde multiples hilos.
     */
    public Record readRecord(long offset, List<FieldSchema> schema) throws IOException {
        try (FileChannel channel = FileChannel.open(dataFilePath, StandardOpenOption.READ)) {
            return readRecord(channel, offset, schema);
        }
    }

    /**
     * Variante de lectura directa reutilizando un FileChannel abierto (ideal para busquedas masivas).
     */
    public static Record readRecord(FileChannel channel, long offset, List<FieldSchema> schema) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);
        readFully(channel, header, offset);
        header.flip();

        boolean active = header.get() == 1;
        int payloadLength = header.getInt();

        ByteBuffer payloadBuf = ByteBuffer.allocate(payloadLength);
        readFully(channel, payloadBuf, offset + Record.HEADER_SIZE);

        Object[] values = BinaryCodec.decodePayload(payloadBuf.array(), schema);
        return new Record(offset, active, payloadLength, values);
    }

    /**
     * Agrega un nuevo registro activo al final del archivo DATA y retorna su offset inicial.
     */
    public synchronized long appendRecord(Object[] values, List<FieldSchema> schema) throws IOException {
        Files.createDirectories(dataFilePath.getParent());
        byte[] encoded = BinaryCodec.encodeRecord(true, values, schema);

        try (FileChannel channel = FileChannel.open(
                dataFilePath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.READ)) {
            long offset = channel.size();
            ByteBuffer buf = ByteBuffer.wrap(encoded);
            writeFully(channel, buf, offset);
            return offset;
        }
    }

    /**
     * Marca logicamente un registro como eliminado (Flag_Activo = 0) en O(1) sin mover datos.
     * Retorna true si el registro estaba activo y paso a eliminado; false si ya estaba eliminado.
     */
    public synchronized boolean logicalDelete(long offset) throws IOException {
        try (FileChannel channel = FileChannel.open(
                dataFilePath, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer flagBuf = ByteBuffer.allocate(1);
            readFully(channel, flagBuf, offset);
            if (flagBuf.get(0) == 0) {
                return false;
            }
            ByteBuffer zero = ByteBuffer.wrap(new byte[]{0});
            writeFully(channel, zero, offset);
            return true;
        }
    }

    /**
     * Actualiza un registro de longitud variable: marca el antiguo como eliminado (Flag=0)
     * e inserta la nueva version al final del archivo DATA. Retorna el nuevo offset.
     */
    public synchronized long updateRecord(long oldOffset, Object[] newValues, List<FieldSchema> schema)
            throws IOException {
        boolean deleted = logicalDelete(oldOffset);
        if (!deleted) {
            throw new IOException("No se puede actualizar: el registro en offset " + oldOffset + " ya esta eliminado.");
        }
        return appendRecord(newValues, schema);
    }

    /**
     * Lee una pagina de registros (opcionalmente solo activos) para mostrar en la app web.
     */
    public List<Record> listRecords(List<FieldSchema> schema, int skip, int limit, boolean onlyActive)
            throws IOException {
        List<Record> results = new ArrayList<>();
        if (!Files.exists(dataFilePath)) {
            return results;
        }

        try (FileChannel channel = FileChannel.open(dataFilePath, StandardOpenOption.READ)) {
            long fileSize = channel.size();
            long pos = 0;
            int seen = 0;
            ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);

            while (pos < fileSize && results.size() < limit) {
                header.clear();
                readFully(channel, header, pos);
                header.flip();

                boolean active = header.get() == 1;
                int payloadLen = header.getInt();

                if (!onlyActive || active) {
                    if (seen >= skip) {
                        ByteBuffer payloadBuf = ByteBuffer.allocate(payloadLen);
                        readFully(channel, payloadBuf, pos + Record.HEADER_SIZE);
                        Object[] values = BinaryCodec.decodePayload(payloadBuf.array(), schema);
                        results.add(new Record(pos, active, payloadLen, values));
                    }
                    seen++;
                }
                pos += Record.HEADER_SIZE + (long) payloadLen;
            }
        }
        return results;
    }

    /**
     * Calcula los limites [startOffset, endOffset) alineados al inicio de registros reales
     * para dividir el archivo DATA en K bloques disjuntos (usado por INDEX y PACK paralelos).
     */
    public long[] computeChunkBoundaries(int chunks) throws IOException {
        if (chunks <= 1) {
            return new long[]{0L, getFileSize()};
        }
        long fileSize = getFileSize();
        if (fileSize == 0) {
            return new long[]{0L, 0L};
        }

        List<Long> boundaries = new ArrayList<>(chunks + 1);
        boundaries.add(0L);
        long targetStep = fileSize / chunks;

        try (FileChannel channel = FileChannel.open(dataFilePath, StandardOpenOption.READ)) {
            ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);
            long pos = 0L;
            int nextChunk = 1;

            while (pos < fileSize && nextChunk < chunks) {
                header.clear();
                readFully(channel, header, pos);
                header.flip();
                header.get(); // flag
                int payloadLen = header.getInt();
                pos += Record.HEADER_SIZE + (long) payloadLen;

                if (pos >= targetStep * nextChunk && pos < fileSize) {
                    boundaries.add(pos);
                    nextChunk++;
                }
            }
        }

        if (boundaries.get(boundaries.size() - 1) != fileSize) {
            boundaries.add(fileSize);
        }

        long[] result = new long[boundaries.size()];
        for (int i = 0; i < boundaries.size(); i++) {
            result[i] = boundaries.get(i);
        }
        return result;
    }

    public static void readFully(FileChannel channel, ByteBuffer buf, long position) throws IOException {
        long pos = position;
        while (buf.hasRemaining()) {
            int read = channel.read(buf, pos);
            if (read < 0) {
                throw new IOException("Fin de archivo inesperado leyendo en offset " + pos);
            }
            pos += read;
        }
    }

    public static void writeFully(FileChannel channel, ByteBuffer buf, long position) throws IOException {
        long pos = position;
        while (buf.hasRemaining()) {
            int written = channel.write(buf, pos);
            pos += written;
        }
    }
}
