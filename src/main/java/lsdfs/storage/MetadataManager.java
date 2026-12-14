package lsdfs.storage;

import lsdfs.model.FieldSchema;
import lsdfs.model.Metadata;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Gestiona la persistencia binaria y atomica del archivo de METADATA (registros.meta).
 * No utiliza JSON ni frameworks externos.
 */
public class MetadataManager {

    private static final int MAGIC = 0x4C534446; // "LSDF"
    private static final int FORMAT_VERSION = 1;

    private final Path metadataPath;

    public MetadataManager(Path metadataPath) {
        this.metadataPath = metadataPath;
    }

    public Path getMetadataPath() {
        return metadataPath;
    }

    public boolean exists() {
        return Files.exists(metadataPath);
    }

    /**
     * Guarda la metadata en formato binario mediante escritura atomica (archivo temporal + rename).
     */
    public synchronized void save(Metadata metadata) throws IOException {
        Files.createDirectories(metadataPath.getParent());
        Path tempFile = metadataPath.resolveSibling(metadataPath.getFileName().toString() + ".tmp");

        try (DataOutputStream dos = new DataOutputStream(
                new BufferedOutputStream(Files.newOutputStream(tempFile)))) {
            dos.writeInt(MAGIC);
            dos.writeInt(FORMAT_VERSION);

            dos.writeUTF(metadata.getDatasetName());
            dos.writeUTF(metadata.getDataFilePath());
            dos.writeLong(metadata.getTotalRecords());
            dos.writeLong(metadata.getActiveRecords());
            dos.writeLong(metadata.getDeletedRecords());
            dos.writeLong(metadata.getDataFileSizeBytes());
            dos.writeLong(metadata.getLastIndexedEpochMs());
            dos.writeLong(metadata.getLastPackedEpochMs());

            // Esquema de campos
            List<FieldSchema> schema = metadata.getSchema();
            dos.writeInt(schema.size());
            for (FieldSchema field : schema) {
                dos.writeUTF(field.getName());
                dos.writeByte(field.getType().getCode());
                dos.writeBoolean(field.isIndexable());
            }

            // Estado de los archivos de indice
            Map<String, Metadata.IndexInfo> indexes = metadata.getIndexes();
            dos.writeInt(indexes.size());
            for (Metadata.IndexInfo info : indexes.values()) {
                dos.writeUTF(info.getFieldName());
                dos.writeUTF(info.getFilePath());
                dos.writeLong(info.getEntryCount());
                dos.writeLong(info.getFileSizeBytes());
                dos.writeBoolean(info.isUpToDate());
            }
            dos.flush();
        }

        try {
            Files.move(tempFile, metadataPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            Files.move(tempFile, metadataPath, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /**
     * Carga la metadata desde disco.
     */
    public synchronized Metadata load() throws IOException {
        if (!Files.exists(metadataPath)) {
            throw new IOException("Archivo de metadata no encontrado: " + metadataPath);
        }

        try (DataInputStream dis = new DataInputStream(
                new BufferedInputStream(Files.newInputStream(metadataPath)))) {
            int magic = dis.readInt();
            if (magic != MAGIC) {
                throw new IOException("Archivo de metadata corrupto (magic invalido)");
            }
            int version = dis.readInt();
            if (version != FORMAT_VERSION) {
                throw new IOException("Version de metadata no soportada: " + version);
            }

            String datasetName = dis.readUTF();
            String dataFilePath = dis.readUTF();
            long totalRecords = dis.readLong();
            long activeRecords = dis.readLong();
            long deletedRecords = dis.readLong();
            long dataFileSizeBytes = dis.readLong();
            long lastIndexedEpochMs = dis.readLong();
            long lastPackedEpochMs = dis.readLong();

            int schemaSize = dis.readInt();
            List<FieldSchema> schema = new ArrayList<>(schemaSize);
            for (int i = 0; i < schemaSize; i++) {
                String name = dis.readUTF();
                FieldSchema.FieldType type = FieldSchema.FieldType.fromCode(dis.readByte());
                boolean indexable = dis.readBoolean();
                schema.add(new FieldSchema(name, type, indexable));
            }

            Metadata metadata = new Metadata(datasetName, dataFilePath, schema);
            metadata.setTotalRecords(totalRecords);
            metadata.setActiveRecords(activeRecords);
            metadata.setDeletedRecords(deletedRecords);
            metadata.setDataFileSizeBytes(dataFileSizeBytes);
            metadata.setLastIndexedEpochMs(lastIndexedEpochMs);
            metadata.setLastPackedEpochMs(lastPackedEpochMs);

            int indexCount = dis.readInt();
            for (int i = 0; i < indexCount; i++) {
                String fieldName = dis.readUTF();
                String filePath = dis.readUTF();
                long entryCount = dis.readLong();
                long fileSizeBytes = dis.readLong();
                boolean upToDate = dis.readBoolean();
                metadata.putIndexInfo(new Metadata.IndexInfo(fieldName, filePath, entryCount, fileSizeBytes, upToDate));
            }

            return metadata;
        }
    }
}
