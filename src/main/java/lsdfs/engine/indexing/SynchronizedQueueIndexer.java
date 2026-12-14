package lsdfs.engine.indexing;

import lsdfs.metrics.MetricsCollector;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.FieldSchema;
import lsdfs.model.Metadata;
import lsdfs.storage.DataFileManager;
import lsdfs.storage.IndexFileManager;
import lsdfs.storage.MetadataManager;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Estrategia B (Cola Sincronizada - Patron Productor-Consumidor con BlockingQueue):
 * Permite comparar el tiempo de respuesta (response time) frente a asignar un hilo dedicado por indice.
 *
 * El productor encola los trabajos de indexacion en una cola sincronizada acotada (LinkedBlockingQueue)
 * y mide el responseTimeMs (tiempo de aceptacion/despacho en cola), mientras un pool de consumidores
 * procesa concurrentemente los indices hasta completar el lote (executionTimeMs).
 */
public class SynchronizedQueueIndexer implements IndexingStrategy {

    private static final class IndexJob {
        final FieldSchema field;
        final int fieldIndex;

        IndexJob(FieldSchema field, int fieldIndex) {
            this.field = field;
            this.fieldIndex = fieldIndex;
        }
    }

    private static final IndexJob POISON_PILL = new IndexJob(null, -1);

    @Override
    public String getName() {
        return "SYNCHRONIZED_QUEUE";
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

        int consumerCount = Math.max(1, Math.min(threads, indexableFields.size()));
        BlockingQueue<IndexJob> queue = new LinkedBlockingQueue<>(Math.max(16, indexableFields.size() * 2));
        CountDownLatch latch = new CountDownLatch(indexableFields.size());
        AtomicReference<Throwable> firstError = new AtomicReference<>();
        List<Metadata.IndexInfo> completedInfos = new ArrayList<>(indexableFields.size());

        // Iniciar hilos consumidores que escuchan la cola sincronizada
        List<Thread> consumers = new ArrayList<>(consumerCount);
        for (int i = 0; i < consumerCount; i++) {
            Thread worker = new Thread(() -> {
                while (true) {
                    try {
                        IndexJob job = queue.take();
                        if (job == POISON_PILL) {
                            break;
                        }
                        Metadata.IndexInfo info = ThreadPerIndexStrategy.buildSingleIndex(
                                job.field, job.fieldIndex, schema, dataManager, indexManager, dataFileSize);
                        synchronized (completedInfos) {
                            completedInfos.add(info);
                        }
                        latch.countDown();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (Throwable t) {
                        firstError.compareAndSet(null, t);
                        latch.countDown();
                    }
                }
            }, "lsdfs-queue-consumer-" + i);
            worker.start();
            consumers.add(worker);
        }

        // Productor: encola todas las solicitudes en la cola sincronizada
        try {
            for (FieldSchema field : indexableFields) {
                int fieldIndex = metadata.getFieldIndex(field.getName());
                queue.put(new IndexJob(field, fieldIndex));
            }
            // Tiempo de respuesta del encolado/aceptacion (response time inmediato al cliente)
            double enqueueResponseMs = (System.nanoTime() - startNs) / 1_000_000.0;

            // Senalizar fin de lote a cada consumidor
            for (int i = 0; i < consumerCount; i++) {
                queue.put(POISON_PILL);
            }

            // Esperar a que todos los trabajos de la cola terminen para persistir metadata consistente
            latch.await();
            for (Thread consumer : consumers) {
                consumer.join();
            }

            if (firstError.get() != null) {
                throw new IOException("Error en consumidor de cola sincronizada", firstError.get());
            }

            long activeCount = 0L;
            for (Metadata.IndexInfo info : completedInfos) {
                metadata.putIndexInfo(info);
                activeCount = info.getEntryCount();
            }

            metadata.setLastIndexedEpochMs(System.currentTimeMillis());
            metadataManager.save(metadata);

            double totalExecutionMs = (System.nanoTime() - startNs) / 1_000_000.0;
            return metrics.record(
                    "INDEX",
                    getName(),
                    consumerCount,
                    totalExecutionMs,
                    enqueueResponseMs,
                    activeCount,
                    dataFileSize,
                    dataFileSize
            );
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Cola sincronizada interrumpida durante INDEX()", e);
        }
    }
}
