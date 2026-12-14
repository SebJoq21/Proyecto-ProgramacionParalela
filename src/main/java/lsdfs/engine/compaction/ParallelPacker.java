package lsdfs.engine.compaction;

import lsdfs.engine.indexing.IndexingStrategy;
import lsdfs.metrics.MetricsCollector;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.Metadata;
import lsdfs.model.Record;
import lsdfs.storage.DataFileManager;
import lsdfs.storage.IndexFileManager;
import lsdfs.storage.MetadataManager;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;

/**
 * Compactacion Paralela (Stream Compaction) en formato 100% binario (sin JSON):
 * - Fase 1 (Escaneo Paralelo / Map): cada hilo calcula los bytes activos de su bloque.
 * - Fase 2 (Prefix Sum / Exclusive Scan): calcula el offset destino exacto de cada hilo.
 * - Fase 3 (Escritura Paralela sin Bloqueos): cada hilo escribe sus registros activos en rangos disjuntos
 *   mediante FileChannel.write(buffer, destOffset), sin locks ni sincronizacion.
 */
public class ParallelPacker implements CompactionStrategy {

    private static final int WRITE_BUFFER_BYTES = 64 * 1024;

    private static final class ChunkStats {
        final long activeBytes;
        final long activeRecords;

        ChunkStats(long activeBytes, long activeRecords) {
            this.activeBytes = activeBytes;
            this.activeRecords = activeRecords;
        }
    }

    @Override
    public String getName() {
        return "PARALLEL_STREAM_COMPACTION";
    }

    @Override
    public BenchmarkResult compact(
            Metadata metadata,
            DataFileManager dataManager,
            IndexFileManager indexManager,
            MetadataManager metadataManager,
            MetricsCollector metrics,
            IndexingStrategy postPackIndexer,
            int threads) throws IOException {

        long startNs = System.nanoTime();
        int safeThreads = Math.max(1, threads);
        Path dataPath = dataManager.getDataFilePath();
        long bytesBefore = dataManager.getFileSize();

        if (!Files.exists(dataPath) || bytesBefore == 0) {
            return metrics.record("PACK", getName(), safeThreads, 0.0, 0.0, 0L, bytesBefore, bytesBefore);
        }

        long[] boundaries = dataManager.computeChunkBoundaries(safeThreads);
        int chunks = boundaries.length - 1;
        Path packedPath = dataPath.resolveSibling("registros_packed.bin");

        ForkJoinPool pool = new ForkJoinPool(safeThreads);
        try {
            // FASE 1: Escaneo paralelo (Map) -> contar bytes activos y registros sobrevivientes por bloque
            List<Callable<ChunkStats>> scanTasks = new ArrayList<>(chunks);
            for (int c = 0; c < chunks; c++) {
                long chunkStart = boundaries[c];
                long chunkEnd = boundaries[c + 1];
                scanTasks.add(() -> scanChunk(dataPath, chunkStart, chunkEnd));
            }

            List<Future<ChunkStats>> scanFutures = pool.invokeAll(scanTasks);
            long[] activeBytesPerChunk = new long[chunks];
            long totalSurvivingRecords = 0L;

            for (int c = 0; c < chunks; c++) {
                ChunkStats stats = scanFutures.get(c).get();
                activeBytesPerChunk[c] = stats.activeBytes;
                totalSurvivingRecords += stats.activeRecords;
            }

            // FASE 2: Suma de Prefijos (Exclusive Prefix Sum) -> calcular offset destino por bloque
            long[] destOffsets = new long[chunks];
            long runningOffset = 0L;
            for (int c = 0; c < chunks; c++) {
                destOffsets[c] = runningOffset;
                runningOffset += activeBytesPerChunk[c];
            }
            long bytesAfter = runningOffset;

            // FASE 3: Escritura paralela sin bloqueos en rangos disjuntos mediante FileChannel posicional
            try (FileChannel outChannel = FileChannel.open(
                    packedPath,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE)) {

                List<Callable<Void>> writeTasks = new ArrayList<>(chunks);
                for (int c = 0; c < chunks; c++) {
                    if (activeBytesPerChunk[c] == 0) {
                        continue;
                    }
                    long chunkStart = boundaries[c];
                    long chunkEnd = boundaries[c + 1];
                    long chunkDestOffset = destOffsets[c];
                    writeTasks.add(() -> {
                        writeActiveRecordsToRange(dataPath, outChannel, chunkStart, chunkEnd, chunkDestOffset);
                        return null;
                    });
                }

                List<Future<Void>> writeFutures = pool.invokeAll(writeTasks);
                for (Future<Void> wf : writeFutures) {
                    wf.get();
                }
                outChannel.force(true);
            }

            // FASE 4: Reemplazo atomico y actualizacion de Metadata
            SequentialPacker.replaceAtomically(packedPath, dataPath);

            metadata.setTotalRecords(totalSurvivingRecords);
            metadata.setActiveRecords(totalSurvivingRecords);
            metadata.setDeletedRecords(0L);
            metadata.setDataFileSizeBytes(bytesAfter);
            metadata.setLastPackedEpochMs(System.currentTimeMillis());
            metadata.markAllIndexesStale();
            metadataManager.save(metadata);

            double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
            BenchmarkResult result = metrics.record(
                    "PACK",
                    getName(),
                    safeThreads,
                    elapsedMs,
                    elapsedMs,
                    totalSurvivingRecords,
                    bytesBefore,
                    bytesAfter
            );

            if (postPackIndexer != null) {
                postPackIndexer.indexAll(metadata, dataManager, indexManager, metadataManager, metrics, safeThreads);
            }

            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Compactacion paralela interrumpida", e);
        } catch (ExecutionException e) {
            throw new IOException("Error en trabajador ForkJoinPool durante PACK()", e.getCause());
        } finally {
            pool.shutdownNow();
        }
    }

    private static ChunkStats scanChunk(Path dataPath, long startOffset, long endOffset) throws IOException {
        long activeBytes = 0L;
        long activeRecords = 0L;

        try (FileChannel in = FileChannel.open(dataPath, StandardOpenOption.READ)) {
            ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);
            long pos = startOffset;

            while (pos < endOffset) {
                header.clear();
                DataFileManager.readFully(in, header, pos);
                header.flip();

                byte flag = header.get();
                int payloadLen = header.getInt();
                int recordTotalBytes = Record.HEADER_SIZE + payloadLen;

                if (flag == 1) {
                    activeBytes += recordTotalBytes;
                    activeRecords++;
                }
                pos += recordTotalBytes;
            }
        }
        return new ChunkStats(activeBytes, activeRecords);
    }

    private static void writeActiveRecordsToRange(
            Path dataPath,
            FileChannel outChannel,
            long startOffset,
            long endOffset,
            long destStartOffset) throws IOException {

        try (FileChannel in = FileChannel.open(dataPath, StandardOpenOption.READ)) {
            ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);
            ByteBuffer writeBuf = ByteBuffer.allocate(WRITE_BUFFER_BYTES);
            long readPos = startOffset;
            long writePos = destStartOffset;

            while (readPos < endOffset) {
                header.clear();
                DataFileManager.readFully(in, header, readPos);
                header.flip();

                byte flag = header.get();
                int payloadLen = header.getInt();
                int recordTotalBytes = Record.HEADER_SIZE + payloadLen;

                if (flag == 1) {
                    if (recordTotalBytes > writeBuf.capacity()) {
                        // Volcar buffer actual y escribir registro grande directamente
                        if (writeBuf.position() > 0) {
                            writeBuf.flip();
                            int bytesToWrite = writeBuf.remaining();
                            DataFileManager.writeFully(outChannel, writeBuf, writePos);
                            writePos += bytesToWrite;
                            writeBuf.clear();
                        }
                        ByteBuffer largeBuf = ByteBuffer.allocate(recordTotalBytes);
                        DataFileManager.readFully(in, largeBuf, readPos);
                        largeBuf.flip();
                        DataFileManager.writeFully(outChannel, largeBuf, writePos);
                        writePos += recordTotalBytes;
                    } else {
                        if (writeBuf.remaining() < recordTotalBytes) {
                            writeBuf.flip();
                            int bytesToWrite = writeBuf.remaining();
                            DataFileManager.writeFully(outChannel, writeBuf, writePos);
                            writePos += bytesToWrite;
                            writeBuf.clear();
                        }
                        ByteBuffer slice = ByteBuffer.allocate(recordTotalBytes);
                        DataFileManager.readFully(in, slice, readPos);
                        writeBuf.put(slice.array());
                    }
                }
                readPos += recordTotalBytes;
            }

            if (writeBuf.position() > 0) {
                writeBuf.flip();
                DataFileManager.writeFully(outChannel, writeBuf, writePos);
            }
        }
    }
}
