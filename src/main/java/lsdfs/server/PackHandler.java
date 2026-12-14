package lsdfs.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import lsdfs.engine.compaction.CompactionStrategy;
import lsdfs.engine.compaction.ParallelPacker;
import lsdfs.engine.compaction.SequentialPacker;
import lsdfs.engine.indexing.IndexingStrategy;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.Metadata;

import java.io.IOException;
import java.util.Map;

/**
 * Servicio HTTP de Compactacion Binaria PACK().
 * Endpoints:
 * - POST /api/pack?strategy=SEQUENTIAL|PARALLEL&threads=4&reindex=true&indexStrategy=THREAD_PER_INDEX
 * - GET  /api/pack/metrics
 */
public class PackHandler implements HttpHandler {

    private final LsdfsHttpServer context;

    public PackHandler(LsdfsHttpServer context) {
        this.context = context;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        if (LsdfsHttpServer.handleCorsPreflight(exchange)) return;

        String method = exchange.getRequestMethod().toUpperCase();
        String path = exchange.getRequestURI().getPath();

        if ("GET".equals(method) && path.endsWith("/metrics")) {
            LsdfsHttpServer.sendJson(exchange, 200,
                    LsdfsHttpServer.benchmarkListToJson(context.getMetricsCollector().getHistoryByOperation("PACK")));
            return;
        }

        if (!"POST".equals(method)) {
            LsdfsHttpServer.sendError(exchange, 405, "Use POST /api/pack o GET /api/pack/metrics");
            return;
        }

        Metadata metadata = context.getCurrentMetadata();
        if (metadata == null) {
            LsdfsHttpServer.sendError(exchange, 400, "No hay ningun dataset real cargado para compactar.");
            return;
        }

        Map<String, String> params = LsdfsHttpServer.parseQueryParams(exchange.getRequestURI().getRawQuery());
        String strategyName = params.getOrDefault("strategy", "PARALLEL").toUpperCase();
        int threads = parseThreads(params.get("threads"), Runtime.getRuntime().availableProcessors());
        boolean reindex = !"false".equalsIgnoreCase(params.get("reindex"));
        String indexStrategyName = params.getOrDefault("indexStrategy", "THREAD_PER_INDEX");

        CompactionStrategy packer = "SEQUENTIAL".equals(strategyName)
                ? new SequentialPacker()
                : new ParallelPacker();
        IndexingStrategy postIndexer = reindex ? IndexHandler.resolveStrategy(indexStrategyName) : null;

        context.getRwLock().writeLock().lock();
        try {
            BenchmarkResult result = packer.compact(
                    context.getCurrentMetadata(),
                    context.getDataManager(),
                    context.getIndexManager(),
                    context.getMetadataManager(),
                    context.getMetricsCollector(),
                    postIndexer,
                    threads
            );
            LsdfsHttpServer.sendJson(exchange, 200,
                    "{\"benchmark\":" + LsdfsHttpServer.benchmarkToJson(result)
                            + ",\"metadata\":" + LsdfsHttpServer.metadataToJson(context.getCurrentMetadata()) + "}");
        } catch (Exception e) {
            LsdfsHttpServer.sendError(exchange, 500, "Error ejecutando PACK(): " + e.getMessage());
        } finally {
            context.getRwLock().writeLock().unlock();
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
