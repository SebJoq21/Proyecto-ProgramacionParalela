package lsdfs.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Contiene toda la metadata del repositorio LSDFS:
 * esquema de campos, conteo de registros activos/eliminados, tamanos y estado de los indices.
 */
public class Metadata {

    public static class IndexInfo {
        private final String fieldName;
        private final String filePath;
        private final long entryCount;
        private final long fileSizeBytes;
        private final boolean upToDate;

        public IndexInfo(String fieldName, String filePath, long entryCount, long fileSizeBytes, boolean upToDate) {
            this.fieldName = fieldName;
            this.filePath = filePath;
            this.entryCount = entryCount;
            this.fileSizeBytes = fileSizeBytes;
            this.upToDate = upToDate;
        }

        public String getFieldName() {
            return fieldName;
        }

        public String getFilePath() {
            return filePath;
        }

        public long getEntryCount() {
            return entryCount;
        }

        public long getFileSizeBytes() {
            return fileSizeBytes;
        }

        public boolean isUpToDate() {
            return upToDate;
        }
    }

    private String datasetName;
    private String dataFilePath;
    private long totalRecords;
    private long activeRecords;
    private long deletedRecords;
    private long dataFileSizeBytes;
    private long lastIndexedEpochMs;
    private long lastPackedEpochMs;
    private final List<FieldSchema> schema;
    private final Map<String, IndexInfo> indexes;

    public Metadata(String datasetName, String dataFilePath, List<FieldSchema> schema) {
        this.datasetName = datasetName;
        this.dataFilePath = dataFilePath;
        this.schema = new ArrayList<>(schema);
        this.indexes = new LinkedHashMap<>();
    }

    public String getDatasetName() {
        return datasetName;
    }

    public void setDatasetName(String datasetName) {
        this.datasetName = datasetName;
    }

    public String getDataFilePath() {
        return dataFilePath;
    }

    public void setDataFilePath(String dataFilePath) {
        this.dataFilePath = dataFilePath;
    }

    public long getTotalRecords() {
        return totalRecords;
    }

    public void setTotalRecords(long totalRecords) {
        this.totalRecords = totalRecords;
    }

    public long getActiveRecords() {
        return activeRecords;
    }

    public void setActiveRecords(long activeRecords) {
        this.activeRecords = activeRecords;
    }

    public long getDeletedRecords() {
        return deletedRecords;
    }

    public void setDeletedRecords(long deletedRecords) {
        this.deletedRecords = deletedRecords;
    }

    public long getDataFileSizeBytes() {
        return dataFileSizeBytes;
    }

    public void setDataFileSizeBytes(long dataFileSizeBytes) {
        this.dataFileSizeBytes = dataFileSizeBytes;
    }

    public long getLastIndexedEpochMs() {
        return lastIndexedEpochMs;
    }

    public void setLastIndexedEpochMs(long lastIndexedEpochMs) {
        this.lastIndexedEpochMs = lastIndexedEpochMs;
    }

    public long getLastPackedEpochMs() {
        return lastPackedEpochMs;
    }

    public void setLastPackedEpochMs(long lastPackedEpochMs) {
        this.lastPackedEpochMs = lastPackedEpochMs;
    }

    public List<FieldSchema> getSchema() {
        return Collections.unmodifiableList(schema);
    }

    public int getFieldIndex(String fieldName) {
        for (int i = 0; i < schema.size(); i++) {
            if (schema.get(i).getName().equalsIgnoreCase(fieldName)) {
                return i;
            }
        }
        return -1;
    }

    public List<FieldSchema> getIndexableFields() {
        List<FieldSchema> result = new ArrayList<>();
        for (FieldSchema fs : schema) {
            if (fs.isIndexable()) {
                result.add(fs);
            }
        }
        return result;
    }

    public Map<String, IndexInfo> getIndexes() {
        return Collections.unmodifiableMap(indexes);
    }

    public void putIndexInfo(IndexInfo info) {
        indexes.put(info.getFieldName(), info);
    }

    public void markAllIndexesStale() {
        for (Map.Entry<String, IndexInfo> e : indexes.entrySet()) {
            IndexInfo old = e.getValue();
            e.setValue(new IndexInfo(
                    old.getFieldName(),
                    old.getFilePath(),
                    old.getEntryCount(),
                    old.getFileSizeBytes(),
                    false
            ));
        }
    }

    public double getFragmentationPercent() {
        if (totalRecords == 0) {
            return 0.0;
        }
        return (deletedRecords * 100.0) / totalRecords;
    }
}
