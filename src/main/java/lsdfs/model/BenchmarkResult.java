package lsdfs.model;

/**
 * Resultado de medicion de rendimiento para operaciones INDEX() y PACK().
 * Incluye metricas HPC en la nube: tiempo de ejecucion, response time, Speedup, Eficiencia e I/O Throughput.
 */
public class BenchmarkResult {

    private final String operation;       // "INDEX" o "PACK"
    private final String strategy;        // Ej: "SEQUENTIAL", "THREAD_PER_INDEX", "PARALLEL_DATA", "SYNC_QUEUE"
    private final int threads;
    private final double executionTimeMs;
    private final double responseTimeMs;  // Tiempo hasta aceptar/despachar o responder (clave en cola sincronizada)
    private final double baselineT1Ms;
    private final double speedup;
    private final double efficiencyPercent;
    private final double ioThroughputMBs;
    private final long recordsProcessed;
    private final long bytesBefore;
    private final long bytesAfter;
    private final double spaceRecoveredPercent;
    private final long timestampEpochMs;

    public BenchmarkResult(
            String operation,
            String strategy,
            int threads,
            double executionTimeMs,
            double responseTimeMs,
            double baselineT1Ms,
            double speedup,
            double efficiencyPercent,
            double ioThroughputMBs,
            long recordsProcessed,
            long bytesBefore,
            long bytesAfter,
            double spaceRecoveredPercent,
            long timestampEpochMs) {
        this.operation = operation;
        this.strategy = strategy;
        this.threads = threads;
        this.executionTimeMs = executionTimeMs;
        this.responseTimeMs = responseTimeMs;
        this.baselineT1Ms = baselineT1Ms;
        this.speedup = speedup;
        this.efficiencyPercent = efficiencyPercent;
        this.ioThroughputMBs = ioThroughputMBs;
        this.recordsProcessed = recordsProcessed;
        this.bytesBefore = bytesBefore;
        this.bytesAfter = bytesAfter;
        this.spaceRecoveredPercent = spaceRecoveredPercent;
        this.timestampEpochMs = timestampEpochMs;
    }

    public String getOperation() {
        return operation;
    }

    public String getStrategy() {
        return strategy;
    }

    public int getThreads() {
        return threads;
    }

    public double getExecutionTimeMs() {
        return executionTimeMs;
    }

    public double getResponseTimeMs() {
        return responseTimeMs;
    }

    public double getBaselineT1Ms() {
        return baselineT1Ms;
    }

    public double getSpeedup() {
        return speedup;
    }

    public double getEfficiencyPercent() {
        return efficiencyPercent;
    }

    public double getIoThroughputMBs() {
        return ioThroughputMBs;
    }

    public long getRecordsProcessed() {
        return recordsProcessed;
    }

    public long getBytesBefore() {
        return bytesBefore;
    }

    public long getBytesAfter() {
        return bytesAfter;
    }

    public double getSpaceRecoveredPercent() {
        return spaceRecoveredPercent;
    }

    public long getTimestampEpochMs() {
        return timestampEpochMs;
    }
}
