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
import java.util.PriorityQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;

/**
 * Estrategia de Paralelismo de Datos + Tareas:
 * 1. Divide DATA en K segmentos alineados al inicio de registros reales.
 * 2. Cada hilo del ForkJoinPool lee su segmento, extrae registros activos y ordena sus sublistas locales.
 * 3. Mezcla las K sublistas ordenadas por campo mediante K-Way Merge (PriorityQueue) y escribe los .bin.
 */
public class ParallelDataIndexer implements IndexingStrategy {

    @Override
    public String getName() {
        return "PARALLEL_DATA_FORKJOIN";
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
        int safeThreads = Math.max(1, threads);
        List<FieldSchema> schema = metadata.getSchema();
        List<FieldSchema> indexableFields = metadata.getIndexableFields();
        int indexCount = indexableFields.size();
        long dataFileSize = dataManager.getFileSize();

        if (indexCount == 0 || dataFileSize == 0) {
            return metrics.record("INDEX", getName(), safeThreads, 0.0, 0.0, 0L, dataFileSize, dataFileSize);
        }

        int[] fieldIndices = new int[indexCount];
        for (int i = 0; i < indexCount; i++) {
            fieldIndices[i] = metadata.getFieldIndex(indexableFields.get(i).getName());
        }

        long[] boundaries = dataManager.computeChunkBoundaries(safeThreads);
        int actualChunks = boundaries.length - 1;

        ForkJoinPool pool = new ForkJoinPool(safeThreads);
        try {
            // Fase 1: Escaneo y ordenamiento local paralelo por bloque
            List<Callable<List<List<IndexEntry>>>> chunkTasks = new ArrayList<>(actualChunks);
            for (int c = 0; c < actualChunks; c++) {
                long chunkStart = boundaries[c];
                long chunkEnd = boundaries[c + 1];
                chunkTasks.add(() -> processChunk(dataManager, schema, fieldIndices, chunkStart, chunkEnd));
            }

            List<Future<List<List<IndexEntry>>>> chunkFutures = pool.invokeAll(chunkTasks);
            List<List<List<IndexEntry>>> chunkResults = new ArrayList<>(actualChunks);
            for (Future<List<List<IndexEntry>>> f : chunkFutures) {
                chunkResults.add(f.get());
            }

            // Fase 2: K-Way Merge y escritura binaria en paralelo por cada campo indexable
            List<Callable<Metadata.IndexInfo>> mergeTasks = new ArrayList<>(indexCount);
            for (int fIdx = 0; fIdx < indexCount; fIdx++) {
                final int fieldPos = fIdx;
                final FieldSchema field = indexableFields.get(fIdx);
                mergeTasks.add(() -> {
                    List<List<IndexEntry>> sortedRuns = new ArrayList<>(actualChunks);
                    for (List<List<IndexEntry>> chunkResult : chunkResults) {
                        List<IndexEntry> run = chunkResult.get(fieldPos);
                        if (!run.isEmpty()) {
                            sortedRuns.add(run);
                        }
                    }
                    List<IndexEntry> merged = kWayMerge(sortedRuns);
                    long idxSize = indexManager.writeIndex(field, merged);
                    return new Metadata.IndexInfo(
                            field.getName(),
                            indexManager.getIndexPath(field.getName()).toString(),
                            merged.size(),
                            idxSize,
                            true
                    );
                });
            }

            List<Future<Metadata.IndexInfo>> mergeFutures = pool.invokeAll(mergeTasks);
            long activeCount = 0L;
            for (Future<Metadata.IndexInfo> mf : mergeFutures) {
                Metadata.IndexInfo info = mf.get();
                metadata.putIndexInfo(info);
                activeCount = info.getEntryCount();
            }

            metadata.setLastIndexedEpochMs(System.currentTimeMillis());
            metadataManager.save(metadata);

            double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
            return metrics.record(
                    "INDEX",
                    getName(),
                    safeThreads,
                    elapsedMs,
                    elapsedMs,
                    activeCount,
                    dataFileSize,
                    dataFileSize
            );
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Indexacion paralela interrumpida", e);
        } catch (ExecutionException e) {
            throw new IOException("Error en trabajador ForkJoinPool durante INDEX()", e.getCause());
        } finally {
            pool.shutdownNow();
        }
    }

    private static List<List<IndexEntry>> processChunk(
            DataFileManager dataManager,
            List<FieldSchema> schema,
            int[] fieldIndices,
            long startOffset,
            long endOffset) throws IOException {

        int indexCount = fieldIndices.length;
        List<List<IndexEntry>> localLists = new ArrayList<>(indexCount);
        for (int i = 0; i < indexCount; i++) {
            localLists.add(new ArrayList<>());
        }

        try (FileChannel channel = FileChannel.open(dataManager.getDataFilePath(), StandardOpenOption.READ)) {
            ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);
            long pos = startOffset;

            while (pos < endOffset) {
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
                        localLists.get(i).add(new IndexEntry(key, pos));
                    }
                }
                pos += Record.HEADER_SIZE + (long) payloadLen;
            }
        }

        // Ordenar cada sublista localmente (TimSort O((N/K) log (N/K)))
        for (List<IndexEntry> list : localLists) {
            Collections.sort(list);
        }
        return localLists;
    }

    /**
     * K-Way Merge con cola de prioridad para fusionar K sublistas ya ordenadas.
     */
    private static List<IndexEntry> kWayMerge(List<List<IndexEntry>> sortedRuns) {
        if (sortedRuns.isEmpty()) {
            return Collections.emptyList();
        }
        if (sortedRuns.size() == 1) {
            return sortedRuns.get(0);
        }

        int totalSize = 0;
        for (List<IndexEntry> run : sortedRuns) {
            totalSize += run.size();
        }

        PriorityQueue<RunCursor> pq = new PriorityQueue<>(sortedRuns.size());
        for (List<IndexEntry> run : sortedRuns) {
            if (!run.isEmpty()) {
                pq.offer(new RunCursor(run, 0));
            }
        }

        List<IndexEntry> merged = new ArrayList<>(totalSize);
        while (!pq.isEmpty()) {
            RunCursor cursor = pq.poll();
            merged.add(cursor.current());
            if (cursor.advance()) {
                pq.offer(cursor);
            }
        }
        return merged;
    }

    private static final class RunCursor implements Comparable<RunCursor> {
        private final List<IndexEntry> run;
        private int index;

        RunCursor(List<IndexEntry> run, int index) {
            this.run = run;
            this.index = index;
        }

        IndexEntry current() {
            return run.get(index);
        }

        boolean advance() {
            index++;
            return index < run.size();
        }

        @Override
        public int compareTo(RunCursor other) {
            return this.current().compareTo(other.current());
        }
    }
}
