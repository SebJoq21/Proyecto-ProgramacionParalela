package lsdfs.storage;

import lsdfs.model.FieldSchema;
import lsdfs.model.IndexEntry;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Gestiona la escritura binaria y busqueda binaria O(log N) en disco sobre archivos .bin de indice.
 * Formato binario de indice:
 * - Cabecera (24 bytes): [Magic "LIDX"(4B) | TypeCode(1B) | Pad(3B) | KeyBytes(4B) | EntryCount(8B) | Pad(4B)]
 * - Entradas de tamano fijo: [Key(KeyBytes) | Offset_en_DATA(8B)] ordenadas ascendentemente.
 */
public class IndexFileManager {

    private static final int MAGIC = 0x4C494458; // "LIDX"
    public static final int HEADER_SIZE = 24;
    public static final int STRING_KEY_BYTES = 64;

    private final Path indexesDir;

    public IndexFileManager(Path indexesDir) {
        this.indexesDir = indexesDir;
    }

    public Path getIndexPath(String fieldName) {
        String safeName = fieldName.replaceAll("[^a-zA-Z0-9_-]", "_").toLowerCase();
        return indexesDir.resolve("idx_" + safeName + ".bin");
    }

    public static int getKeyFixedBytes(FieldSchema.FieldType type) {
        switch (type) {
            case INT:
                return 4;
            case LONG:
            case DOUBLE:
                return 8;
            case STRING:
                return STRING_KEY_BYTES;
            default:
                throw new IllegalArgumentException("Tipo no soportado: " + type);
        }
    }

    /**
     * Escribe una lista YA ORDENADA de IndexEntry al archivo binario de indice de forma atomica.
     * Retorna el tamano en bytes del archivo resultante.
     */
    public long writeIndex(FieldSchema field, List<IndexEntry> sortedEntries) throws IOException {
        Files.createDirectories(indexesDir);
        Path finalPath = getIndexPath(field.getName());
        Path tempPath = finalPath.resolveSibling(finalPath.getFileName().toString() + ".tmp");

        FieldSchema.FieldType type = field.getType();
        int keyBytes = getKeyFixedBytes(type);

        try (DataOutputStream dos = new DataOutputStream(
                new BufferedOutputStream(Files.newOutputStream(tempPath), 64 * 1024))) {
            // Cabecera de 24 bytes
            dos.writeInt(MAGIC);
            dos.writeByte(type.getCode());
            dos.writeByte(0);
            dos.writeByte(0);
            dos.writeByte(0);
            dos.writeInt(keyBytes);
            dos.writeLong(sortedEntries.size());
            dos.writeInt(0);

            byte[] strBuf = (type == FieldSchema.FieldType.STRING) ? new byte[STRING_KEY_BYTES] : null;

            for (IndexEntry entry : sortedEntries) {
                writeKey(dos, entry.getKey(), type, strBuf);
                dos.writeLong(entry.getOffset());
            }
            dos.flush();
        }

        try {
            Files.move(tempPath, finalPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            Files.move(tempPath, finalPath, StandardCopyOption.REPLACE_EXISTING);
        }

        return Files.size(finalPath);
    }

    /**
     * Realiza busqueda binaria O(log N) directamente sobre el archivo de indice en disco.
     * Retorna los offsets en DATA de todos los registros que coinciden con la clave (hasta maxResults).
     */
    public List<Long> binarySearch(FieldSchema field, Comparable<?> targetKey, int maxResults) throws IOException {
        Path idxPath = getIndexPath(field.getName());
        List<Long> offsets = new ArrayList<>();
        if (!Files.exists(idxPath)) {
            return offsets;
        }

        try (FileChannel channel = FileChannel.open(idxPath, StandardOpenOption.READ)) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
            DataFileManager.readFully(channel, header, 0);
            header.flip();

            int magic = header.getInt();
            if (magic != MAGIC) {
                throw new IOException("Archivo de indice corrupto: " + idxPath);
            }
            FieldSchema.FieldType type = FieldSchema.FieldType.fromCode(header.get());
            header.position(header.position() + 3);
            int keyBytes = header.getInt();
            long entryCount = header.getLong();

            if (entryCount == 0) {
                return offsets;
            }

            int entrySize = keyBytes + 8;
            ByteBuffer entryBuf = ByteBuffer.allocate(entrySize);
            Comparable<?> normalizedTarget = normalizeKey(targetKey, type);

            long low = 0;
            long high = entryCount - 1;
            long foundIdx = -1;

            while (low <= high) {
                long mid = (low + high) >>> 1;
                long pos = HEADER_SIZE + mid * entrySize;
                entryBuf.clear();
                DataFileManager.readFully(channel, entryBuf, pos);
                entryBuf.flip();

                Comparable<?> midKey = readKey(entryBuf, type, keyBytes);
                int cmp = compareKeys(midKey, normalizedTarget);
                if (cmp == 0) {
                    foundIdx = mid;
                    break;
                } else if (cmp < 0) {
                    low = mid + 1;
                } else {
                    high = mid - 1;
                }
            }

            if (foundIdx == -1) {
                return offsets;
            }

            // Expandir hacia la izquierda para encontrar la primera ocurrencia
            long firstIdx = foundIdx;
            while (firstIdx > 0) {
                long prevPos = HEADER_SIZE + (firstIdx - 1) * entrySize;
                entryBuf.clear();
                DataFileManager.readFully(channel, entryBuf, prevPos);
                entryBuf.flip();
                Comparable<?> prevKey = readKey(entryBuf, type, keyBytes);
                if (compareKeys(prevKey, normalizedTarget) == 0) {
                    firstIdx--;
                } else {
                    break;
                }
            }

            // Recolectar todas las coincidencias contiguas hasta maxResults
            for (long i = firstIdx; i < entryCount && offsets.size() < maxResults; i++) {
                long pos = HEADER_SIZE + i * entrySize;
                entryBuf.clear();
                DataFileManager.readFully(channel, entryBuf, pos);
                entryBuf.flip();
                Comparable<?> k = readKey(entryBuf, type, keyBytes);
                if (compareKeys(k, normalizedTarget) != 0) {
                    break;
                }
                long dataOffset = entryBuf.getLong();
                offsets.add(dataOffset);
            }
        }
        return offsets;
    }

    private static void writeKey(DataOutputStream dos, Comparable<?> key, FieldSchema.FieldType type, byte[] strBuf)
            throws IOException {
        switch (type) {
            case INT:
                dos.writeInt(((Number) key).intValue());
                break;
            case LONG:
                dos.writeLong(((Number) key).longValue());
                break;
            case DOUBLE:
                dos.writeDouble(((Number) key).doubleValue());
                break;
            case STRING:
                Arrays.fill(strBuf, (byte) 0);
                byte[] utf = key.toString().getBytes(StandardCharsets.UTF_8);
                int len = Math.min(utf.length, STRING_KEY_BYTES);
                System.arraycopy(utf, 0, strBuf, 0, len);
                dos.write(strBuf);
                break;
            default:
                throw new IllegalArgumentException("Tipo no soportado: " + type);
        }
    }

    private static Comparable<?> readKey(ByteBuffer buf, FieldSchema.FieldType type, int keyBytes) {
        switch (type) {
            case INT:
                return buf.getInt();
            case LONG:
                return buf.getLong();
            case DOUBLE:
                return buf.getDouble();
            case STRING:
                byte[] raw = new byte[keyBytes];
                buf.get(raw);
                int len = keyBytes;
                while (len > 0 && raw[len - 1] == 0) {
                    len--;
                }
                return new String(raw, 0, len, StandardCharsets.UTF_8);
            default:
                throw new IllegalArgumentException("Tipo no soportado: " + type);
        }
    }

    private static Comparable<?> normalizeKey(Comparable<?> key, FieldSchema.FieldType type) {
        if (type == FieldSchema.FieldType.STRING) {
            byte[] utf = key.toString().getBytes(StandardCharsets.UTF_8);
            if (utf.length > STRING_KEY_BYTES) {
                return new String(utf, 0, STRING_KEY_BYTES, StandardCharsets.UTF_8);
            }
            return key.toString();
        }
        return key;
    }

    @SuppressWarnings("unchecked")
    private static int compareKeys(Comparable<?> a, Comparable<?> b) {
        return ((Comparable<Object>) a).compareTo(b);
    }
}
