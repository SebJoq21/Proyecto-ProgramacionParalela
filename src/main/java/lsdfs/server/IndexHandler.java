package lsdfs.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import lsdfs.engine.indexing.IndexingStrategy;
import lsdfs.engine.indexing.ParallelDataIndexer;
import lsdfs.engine.indexing.SequentialIndexer;
import lsdfs.engine.indexing.SynchronizedQueueIndexer;
import lsdfs.engine.indexing.ThreadPerIndexStrategy;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.Metadata;

import java.io.IOException;
import java.util.Map;

/**
 * Servicio HTTP de Reindexacion INDEX().
 * Endpoints:
 * - POST /api/index?strategy=SEQUENTIAL|THREAD_PER_INDEX|PARALLEL_DATA|SYNCHRONIZED_QUEUE&threads=4
 * - GET  /api/index/metrics
 */
public class IndexHandler implements HttpHandler {

    private final LsdfsHttpServer context;

    public IndexHandler(LsdfsHttpServer context) {
        this.context = context;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        if (LsdfsHttpServer.handleCorsPreflight(exchange)) return;

        String method = exchange.getRequestMethod().toUpperCase();
        String path = exchange.getRequestURI().getPath();

        if ("GET".equals(method) && path.endsWith("/metrics")) {
            LsdfsHttpServer.sendJson(exchange, 200,
                    LsdfsHttpServer.benchmarkListToJson(context.getMetricsCollector().getHistoryByOperation("INDEX")));
            return;
        }

        if (!"POST".equals(method)) {
            LsdfsHttpServer.sendError(exchange, 405, "Use POST /api/index o GET /api/index/metrics");
            return;
        }

        Metadata metadata = context.getCurrentMetadata();
        if (metadata == null) {
            LsdfsHttpServer.sendError(exchange, 400, "No hay ningun dataset real cargado para indexar.");
            return;
        }

        Map<String, String> params = LsdfsHttpServer.parseQueryParams(exchange.getRequestURI().getRawQuery());
        String strategyName = params.getOrDefault("strategy", "THREAD_PER_INDEX").toUpperCase();
        int threads = parseThreads(params.get("threads"), Runtime.getRuntime().availableProcessors());
        IndexingStrategy strategy = resolveStrategy(strategyName);

        context.getRwLock().writeLock().lock();
        try {
            BenchmarkResult result = strategy.indexAll(
                    context.getCurrentMetadata(),
                    context.getDataManager(),
                    context.getIndexManager(),
                    context.getMetadataManager(),
                    context.getMetricsCollector(),
                    threads
            );
            LsdfsHttpServer.sendJson(exchange, 200,
                    "{\"benchmark\":" + LsdfsHttpServer.benchmarkToJson(result)
                            + ",\"metadata\":" + LsdfsHttpServer.metadataToJson(context.getCurrentMetadata()) + "}");
        } catch (Exception e) {
            LsdfsHttpServer.sendError(exchange, 500, "Error ejecutando INDEX(): " + e.getMessage());
        } finally {
            context.getRwLock().writeLock().unlock();
        }
    }

    public static IndexingStrategy resolveStrategy(String name) {
        switch (name.toUpperCase()) {
            case "SEQUENTIAL":
                return new SequentialIndexer();
            case "PARALLEL_DATA":
            case "PARALLEL_DATA_FORKJOIN":
                return new ParallelDataIndexer();
            case "SYNCHRONIZED_QUEUE":
            case "QUEUE":
                return new SynchronizedQueueIndexer();
            case "THREAD_PER_INDEX":
            default:
                return new ThreadPerIndexStrategy();
        }
    }

    private static int parseThreads(String raw, int def) {
        if (raw == null || raw.isEmpty()) return Math.max(1, def);
        try {
            return Math.max(1, Math.min(64, Integer.parseInt(raw)));
        } catch (NumberFormatException e) {
            return Math.max(1, def);
        }
    }
}
