package lsdfs.engine.indexing;

import lsdfs.metrics.MetricsCollector;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.Metadata;
import lsdfs.storage.DataFileManager;
import lsdfs.storage.IndexFileManager;
import lsdfs.storage.MetadataManager;

import java.io.IOException;

/**
 * Contrato comun para todas las estrategias de reindexacion INDEX().
 * Permite comparar ejecucion secuencial, 1 hilo por indice, paralelismo de datos y cola sincronizada.
 */
public interface IndexingStrategy {

    String getName();

    BenchmarkResult indexAll(
            Metadata metadata,
            DataFileManager dataManager,
            IndexFileManager indexManager,
            MetadataManager metadataManager,
            MetricsCollector metrics,
            int threads
    ) throws IOException;
}
