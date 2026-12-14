package lsdfs.engine.compaction;

import lsdfs.engine.indexing.IndexingStrategy;
import lsdfs.metrics.MetricsCollector;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.Metadata;
import lsdfs.storage.DataFileManager;
import lsdfs.storage.IndexFileManager;
import lsdfs.storage.MetadataManager;

import java.io.IOException;

/**
 * Contrato comun para las estrategias de compactacion binaria PACK().
 * Elimina fisicamente los registros con Flag_Activo = 0 sin utilizar formato JSON.
 */
public interface CompactionStrategy {

    String getName();

    BenchmarkResult compact(
            Metadata metadata,
            DataFileManager dataManager,
            IndexFileManager indexManager,
            MetadataManager metadataManager,
            MetricsCollector metrics,
            IndexingStrategy postPackIndexer,
            int threads
    ) throws IOException;
}
