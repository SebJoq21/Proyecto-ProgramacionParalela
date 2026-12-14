package lsdfs.engine.compaction;

import lsdfs.engine.indexing.IndexingStrategy;
import lsdfs.metrics.MetricsCollector;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.Metadata;
import lsdfs.model.Record;
import lsdfs.storage.DataFileManager;
import lsdfs.storage.IndexFileManager;
import lsdfs.storage.MetadataManager;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/**
 * Implementacion secuencial (1 hilo) del servicio de compactacion PACK().
 * Genera un archivo binario compactado sin huecos y sirve como linea base T1 para medir Speedup.
 */
public class SequentialPacker implements CompactionStrategy {

    @Override
    public String getName() {
        return "SEQUENTIAL";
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
        Path dataPath = dataManager.getDataFilePath();
        long bytesBefore = dataManager.getFileSize();

        if (!Files.exists(dataPath) || bytesBefore == 0) {
            return metrics.record("PACK", getName(), 1, 0.0, 0.0, 0L, bytesBefore, bytesBefore);
        }

        Path packedPath = dataPath.resolveSibling("registros_packed.bin");
        long survivingRecords = 0L;
        long bytesAfter = 0L;

        try (FileChannel in = FileChannel.open(dataPath, StandardOpenOption.READ);
             OutputStream out = new BufferedOutputStream(Files.newOutputStream(packedPath), 256 * 1024)) {

            ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);
            long pos = 0L;

            while (pos < bytesBefore) {
                header.clear();
                DataFileManager.readFully(in, header, pos);
                header.flip();

                byte flag = header.get();
                int payloadLen = header.getInt();
                int recordTotalBytes = Record.HEADER_SIZE + payloadLen;

                if (flag == 1) {
                    ByteBuffer recordBuf = ByteBuffer.allocate(recordTotalBytes);
                    DataFileManager.readFully(in, recordBuf, pos);
                    out.write(recordBuf.array());
                    survivingRecords++;
                    bytesAfter += recordTotalBytes;
                }
                pos += recordTotalBytes;
            }
            out.flush();
        }

        replaceAtomically(packedPath, dataPath);

        metadata.setTotalRecords(survivingRecords);
        metadata.setActiveRecords(survivingRecords);
        metadata.setDeletedRecords(0L);
        metadata.setDataFileSizeBytes(bytesAfter);
        metadata.setLastPackedEpochMs(System.currentTimeMillis());
        metadata.markAllIndexesStale();
        metadataManager.save(metadata);

        double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
        BenchmarkResult result = metrics.record(
                "PACK",
                getName(),
                1,
                elapsedMs,
                elapsedMs,
                survivingRecords,
                bytesBefore,
                bytesAfter
        );

        if (postPackIndexer != null) {
            postPackIndexer.indexAll(metadata, dataManager, indexManager, metadataManager, metrics, 1);
        }

        return result;
    }

    static void replaceAtomically(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
