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
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Estrategia A (Paralelismo de Tareas): asigna un hilo dedicado por cada campo/indice.
 * Cada hilo abre su propio FileChannel de solo lectura, extrae su columna, ordena y escribe su .bin.
 */
public class ThreadPerIndexStrategy implements IndexingStrategy {

    @Override
    public String getName() {
        return "THREAD_PER_INDEX";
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
        long dataFileSize = dataManager.getFileSize();

        if (indexableFields.isEmpty()) {
            return metrics.record("INDEX", getName(), 1, 0.0, 0.0, 0L, dataFileSize, dataFileSize);
        }

        int poolSize = Math.max(1, Math.min(threads, indexableFields.size()));
        ExecutorService executor = Executors.newFixedThreadPool(poolSize);

        List<Future<Metadata.IndexInfo>> futures = new ArrayList<>(indexableFields.size());

        try {
            for (FieldSchema field : indexableFields) {
                int fieldIndex = metadata.getFieldIndex(field.getName());
                Callable<Metadata.IndexInfo> task = () -> buildSingleIndex(
                        field, fieldIndex, schema, dataManager, indexManager, dataFileSize);
                futures.add(executor.submit(task));
            }

            long activeCount = 0L;
            for (Future<Metadata.IndexInfo> future : futures) {
                Metadata.IndexInfo info = future.get();
                metadata.putIndexInfo(info);
                activeCount = info.getEntryCount();
            }

            metadata.setLastIndexedEpochMs(System.currentTimeMillis());
            metadataManager.save(metadata);

            double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
            return metrics.record(
                    "INDEX",
                    getName(),
                    poolSize,
                    elapsedMs,
                    elapsedMs,
                    activeCount,
                    dataFileSize,
                    dataFileSize
            );
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Indexacion interrumpida en ThreadPerIndexStrategy", e);
        } catch (ExecutionException e) {
            throw new IOException("Error ejecutando hilo de indexacion", e.getCause());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Construye el indice binario de un unico campo leyendo DATA de forma independiente.
     */
    static Metadata.IndexInfo buildSingleIndex(
            FieldSchema field,
            int fieldIndex,
            List<FieldSchema> schema,
            DataFileManager dataManager,
            IndexFileManager indexManager,
            long dataFileSize) throws IOException {

        List<IndexEntry> entries = new ArrayList<>();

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
                    Comparable<?> key = BinaryCodec.extractField(payloadBuf.array(), schema, fieldIndex);
                    entries.add(new IndexEntry(key, pos));
                }
                pos += Record.HEADER_SIZE + (long) payloadLen;
            }
        }

        Collections.sort(entries);
        long idxSize = indexManager.writeIndex(field, entries);

        return new Metadata.IndexInfo(
                field.getName(),
                indexManager.getIndexPath(field.getName()).toString(),
                entries.size(),
                idxSize,
                true
        );
    }
}
