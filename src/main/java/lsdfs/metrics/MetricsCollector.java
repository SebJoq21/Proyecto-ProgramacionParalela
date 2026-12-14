package lsdfs.metrics;

import lsdfs.model.BenchmarkResult;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Recolector thread-safe de metricas HPC para INDEX() y PACK().
 * Calcula Speedup (Sp = T1 / Tp), Eficiencia (Ep = Sp / p * 100), I/O Throughput y espacio recuperado.
 */
public class MetricsCollector {

    private final Map<String, Double> baselineT1Ms = new ConcurrentHashMap<>();
    private final List<BenchmarkResult> history = new CopyOnWriteArrayList<>();

    /**
     * Registra una ejecucion de INDEX() o PACK() y calcula automaticamente Speedup y Eficiencia.
     */
    public BenchmarkResult record(
            String operation,
            String strategy,
            int threads,
            double executionTimeMs,
            double responseTimeMs,
            long recordsProcessed,
            long bytesBefore,
            long bytesAfter) {

        int safeThreads = Math.max(1, threads);
        double safeExecMs = Math.max(0.001, executionTimeMs);

        // Si es la ejecucion secuencial (1 hilo o estrategia SEQUENTIAL), actualizar linea base T1
        if (safeThreads == 1 || "SEQUENTIAL".equalsIgnoreCase(strategy)) {
            baselineT1Ms.put(operation, safeExecMs);
        }

        double t1 = baselineT1Ms.getOrDefault(operation, safeExecMs);
        double speedup = t1 / safeExecMs;
        double efficiencyPercent = (speedup / safeThreads) * 100.0;

        double totalMB = bytesBefore / (1024.0 * 1024.0);
        double seconds = safeExecMs / 1000.0;
        double ioThroughputMBs = seconds > 0 ? (totalMB / seconds) : 0.0;

        double spaceRecoveredPercent = 0.0;
        if (bytesBefore > 0 && bytesAfter < bytesBefore) {
            spaceRecoveredPercent = ((bytesBefore - bytesAfter) * 100.0) / bytesBefore;
        }

        BenchmarkResult result = new BenchmarkResult(
                operation,
                strategy,
                safeThreads,
                round2(executionTimeMs),
                round2(responseTimeMs),
                round2(t1),
                round2(speedup),
                round2(efficiencyPercent),
                round2(ioThroughputMBs),
                recordsProcessed,
                bytesBefore,
                bytesAfter,
                round2(spaceRecoveredPercent),
                System.currentTimeMillis()
        );

        history.add(result);
        return result;
    }

    public List<BenchmarkResult> getHistory() {
        return Collections.unmodifiableList(new ArrayList<>(history));
    }

    public List<BenchmarkResult> getHistoryByOperation(String operation) {
        List<BenchmarkResult> filtered = new ArrayList<>();
        for (BenchmarkResult r : history) {
            if (r.getOperation().equalsIgnoreCase(operation)) {
                filtered.add(r);
            }
        }
        return filtered;
    }

    public Double getBaselineT1(String operation) {
        return baselineT1Ms.get(operation);
    }

    public void clear() {
        history.clear();
        baselineT1Ms.clear();
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
