package lsdfs.engine.indexing;

import lsdfs.metrics.MetricsCollector;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.FieldSchema;
import lsdfs.model.IndexEntry;
import lsdfs.model.Metadata;
import lsdfs.model.Record;
import lsdfs.storage.BinaryCodec;
import lsdfs.storage.DataFileManager;
import lsdfs.storage.IndexFileManager;
import lsdfs.storage.MetadataManager;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Implementacion secuencial (1 hilo) del servicio INDEX().
 * Sirve como linea base (T1) para calcular Speedup y Eficiencia frente a las versiones paralelas.
 */
public class SequentialIndexer implements IndexingStrategy {

    @Override
    public String getName() {
        return "SEQUENTIAL";
    }

    @Override
    public BenchmarkResult indexAll(
            Metadata metadata,
            DataFileManager dataManager,
            IndexFileManager indexManager,
            MetadataManager metadataManager,
            MetricsCollector metrics,
            int threads) throws IOException {

        long startNs = System.nanoTime();
        List<FieldSchema> schema = metadata.getSchema();
        List<FieldSchema> indexableFields = metadata.getIndexableFields();
        int indexCount = indexableFields.size();

        int[] fieldIndices = new int[indexCount];
        List<List<IndexEntry>> allEntries = new ArrayList<>(indexCount);
        for (int i = 0; i < indexCount; i++) {
            fieldIndices[i] = metadata.getFieldIndex(indexableFields.get(i).getName());
            allEntries.add(new ArrayList<>());
        }

        long activeCount = 0L;
        long dataFileSize = dataManager.getFileSize();

        try (FileChannel channel = FileChannel.open(dataManager.getDataFilePath(), StandardOpenOption.READ)) {
            ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);
            long pos = 0L;

            while (pos < dataFileSize) {
                header.clear();
                DataFileManager.readFully(channel, header, pos);
                header.flip();

                boolean active = header.get() == 1;
                int payloadLen = header.getInt();

                if (active) {
                    ByteBuffer payloadBuf = ByteBuffer.allocate(payloadLen);
                    DataFileManager.readFully(channel, payloadBuf, pos + Record.HEADER_SIZE);
                    Object[] values = BinaryCodec.decodePayload(payloadBuf.array(), schema);

                    for (int i = 0; i < indexCount; i++) {
                        Comparable<?> key = (Comparable<?>) values[fieldIndices[i]];
                        allEntries.get(i).add(new IndexEntry(key, pos));
                    }
                    activeCount++;
                }
                pos += Record.HEADER_SIZE + (long) payloadLen;
            }
        }

        // Ordenar y volcar cada archivo de indice binario secuencialmente
        for (int i = 0; i < indexCount; i++) {
            FieldSchema field = indexableFields.get(i);
            List<IndexEntry> entries = allEntries.get(i);
            Collections.sort(entries);
            long idxSize = indexManager.writeIndex(field, entries);
            metadata.putIndexInfo(new Metadata.IndexInfo(
                    field.getName(),
                    indexManager.getIndexPath(field.getName()).toString(),
                    entries.size(),
                    idxSize,
                    true
            ));
        }

        metadata.setLastIndexedEpochMs(System.currentTimeMillis());
        metadataManager.save(metadata);

        double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
        // En ejecucion secuencial bloqueante, el response time coincide con el tiempo total de ejecucion
        return metrics.record(
                "INDEX",
                getName(),
                1,
                elapsedMs,
                elapsedMs,
                activeCount,
                dataFileSize,
                dataFileSize
        );
    }
}
