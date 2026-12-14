package lsdfs.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import lsdfs.metrics.MetricsCollector;
import lsdfs.model.BenchmarkResult;
import lsdfs.model.FieldSchema;
import lsdfs.model.Metadata;
import lsdfs.model.Record;
import lsdfs.storage.DataFileManager;
import lsdfs.storage.IndexFileManager;
import lsdfs.storage.MetadataManager;
import lsdfs.storage.RealDatasetLoader;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * Servidor HTTP en Java puro (com.sun.net.httpserver.HttpServer, cero frameworks).
 * Coordina el acceso concurrente al repositorio LSDFS mediante ReentrantReadWriteLock
 * y sirve tanto los endpoints de los servicios INDEX/PACK como la app web estatica.
 */
public class LsdfsHttpServer {

    private final int port;
    private final Path webDir;
    private final Path datasetDir;
    private final DataFileManager dataManager;
    private final MetadataManager metadataManager;
    private final IndexFileManager indexManager;
    private final RealDatasetLoader datasetLoader;
    private final MetricsCollector metricsCollector;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();

    private volatile Metadata currentMetadata;
    private HttpServer server;

    public LsdfsHttpServer(
            int port,
            Path webDir,
            Path datasetDir,
            DataFileManager dataManager,
            MetadataManager metadataManager,
            IndexFileManager indexManager,
            RealDatasetLoader datasetLoader,
            MetricsCollector metricsCollector,
            Metadata initialMetadata) {
        this.port = port;
        this.webDir = webDir;
        this.datasetDir = datasetDir;
        this.dataManager = dataManager;
        this.metadataManager = metadataManager;
        this.indexManager = indexManager;
        this.datasetLoader = datasetLoader;
        this.metricsCollector = metricsCollector;
        this.currentMetadata = initialMetadata;
    }

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        int httpThreads = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
        server.setExecutor(Executors.newFixedThreadPool(httpThreads));

        // Endpoints de servicios LSDFS
        server.createContext("/api/metadata", new MetadataHandler(this));
        server.createContext("/api/data", new DataHandler(this));
        server.createContext("/api/index", new IndexHandler(this));
        server.createContext("/api/pack", new PackHandler(this));
        server.createContext("/api/metrics", this::handleMetrics);
        server.createContext("/api/datasets", this::handleDatasets);

        // Archivos estaticos de la aplicacion web sencilla
        server.createContext("/", this::handleStatic);

        server.start();
    }

    public void stop() {
        if (server != null) {
            server.stop(1);
        }
    }

    public DataFileManager getDataManager() {
        return dataManager;
    }

    public MetadataManager getMetadataManager() {
        return metadataManager;
    }

    public IndexFileManager getIndexManager() {
        return indexManager;
    }

    public MetricsCollector getMetricsCollector() {
        return metricsCollector;
    }

    public ReentrantReadWriteLock getRwLock() {
        return rwLock;
    }

    public Metadata getCurrentMetadata() {
        return currentMetadata;
    }

    public void setCurrentMetadata(Metadata metadata) {
        this.currentMetadata = metadata;
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) return;
        String method = exchange.getRequestMethod();
        if ("GET".equalsIgnoreCase(method)) {
            sendJson(exchange, 200, benchmarkListToJson(metricsCollector.getHistory()));
        } else if ("DELETE".equalsIgnoreCase(method)) {
            metricsCollector.clear();
            sendJson(exchange, 200, "{\"status\":\"cleared\"}");
        } else {
            sendError(exchange, 405, "Metodo no permitido");
        }
    }

    private void handleDatasets(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) return;
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();

        if ("GET".equalsIgnoreCase(method)) {
            List<String> csvFiles = new ArrayList<>();
            if (Files.exists(datasetDir)) {
                try (Stream<Path> stream = Files.list(datasetDir)) {
                    stream.filter(p -> Files.isRegularFile(p) && p.getFileName().toString().toLowerCase().endsWith(".csv"))
                          .sorted()
                          .forEach(p -> csvFiles.add(p.getFileName().toString()));
                }
            }
            StringBuilder sb = new StringBuilder("{\"datasets\":[");
            for (int i = 0; i < csvFiles.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('"').append(escapeJson(csvFiles.get(i))).append('"');
            }
            sb.append("]}");
            sendJson(exchange, 200, sb.toString());
        } else if ("POST".equalsIgnoreCase(method) && path.endsWith("/upload")) {
            Map<String, String> params = parseQueryParams(exchange.getRequestURI().getRawQuery());
            String rawName = params.getOrDefault("file", "dataset_subido.csv");
            String safeName = rawName.replaceAll("[^a-zA-Z0-9._-]", "_");
            if (!safeName.toLowerCase().endsWith(".csv")) {
                safeName = safeName + ".csv";
            }
            Files.createDirectories(datasetDir);
            Path csvPath = datasetDir.resolve(safeName);

            rwLock.writeLock().lock();
            try {
                long startNs = System.nanoTime();
                try (InputStream is = exchange.getRequestBody()) {
                    Files.copy(is, csvPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                }
                Metadata loaded = datasetLoader.loadFromCsv(csvPath);
                this.currentMetadata = loaded;
                metricsCollector.clear();
                double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
                sendJson(exchange, 200, "{\"status\":\"uploaded\",\"file\":\"" + escapeJson(safeName)
                        + "\",\"loadTimeMs\":" + Math.round(elapsedMs * 100.0) / 100.0
                        + ",\"metadata\":" + metadataToJson(loaded) + "}");
            } catch (Exception e) {
                sendError(exchange, 500, "Error subiendo o importando CSV: " + e.getMessage());
            } finally {
                rwLock.writeLock().unlock();
            }
        } else if ("POST".equalsIgnoreCase(method) && path.endsWith("/load")) {
            Map<String, String> params = parseQueryParams(exchange.getRequestURI().getRawQuery());
            String fileName = params.get("file");
            if (fileName == null || fileName.isEmpty() || fileName.contains("..") || fileName.contains("/") || fileName.contains("\\")) {
                sendError(exchange, 400, "Parametro 'file' invalido");
                return;
            }
            Path csvPath = datasetDir.resolve(fileName);
            if (!Files.exists(csvPath)) {
                sendError(exchange, 404, "No existe el dataset CSV: " + fileName);
                return;
            }
            rwLock.writeLock().lock();
            try {
                long startNs = System.nanoTime();
                Metadata loaded = datasetLoader.loadFromCsv(csvPath);
                this.currentMetadata = loaded;
                metricsCollector.clear();
                double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
                sendJson(exchange, 200, "{\"status\":\"loaded\",\"loadTimeMs\":"
                        + Math.round(elapsedMs * 100.0) / 100.0
                        + ",\"metadata\":" + metadataToJson(loaded) + "}");
            } finally {
                rwLock.writeLock().unlock();
            }
        } else {
            sendError(exchange, 405, "Metodo no permitido");
        }
    }

    private void handleStatic(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendError(exchange, 405, "Metodo no permitido");
            return;
        }

        String reqPath = exchange.getRequestURI().getPath();
        if ("/".equals(reqPath) || reqPath.isEmpty()) {
            reqPath = "/index.html";
        }
        if (reqPath.contains("..")) {
            sendError(exchange, 403, "Ruta no permitida");
            return;
        }

        Path filePath = webDir.resolve(reqPath.substring(1)).normalize();
        if (!filePath.startsWith(webDir.normalize()) || !Files.exists(filePath) || Files.isDirectory(filePath)) {
            sendError(exchange, 404, "Recurso no encontrado: " + reqPath);
            return;
        }

        byte[] content = Files.readAllBytes(filePath);
        exchange.getResponseHeaders().set("Content-Type", detectContentType(filePath.getFileName().toString()));
        exchange.sendResponseHeaders(200, content.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(content);
        }
    }

    private static String detectContentType(String name) {
        String lower = name.toLowerCase();
        if (lower.endsWith(".html")) return "text/html; charset=UTF-8";
        if (lower.endsWith(".css")) return "text/css; charset=UTF-8";
        if (lower.endsWith(".js")) return "application/javascript; charset=UTF-8";
        if (lower.endsWith(".svg")) return "image/svg+xml";
        if (lower.endsWith(".png")) return "image/png";
        return "application/octet-stream";
    }

    // ==================== Utilidades HTTP y serializacion JSON sin dependencias ====================

    public static boolean handleCorsPreflight(HttpExchange exchange) throws IOException {
        exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
        exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
        if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
            return true;
        }
        return false;
    }

    public static void sendJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    public static void sendError(HttpExchange exchange, int status, String message) throws IOException {
        sendJson(exchange, status, "{\"error\":\"" + escapeJson(message) + "\"}");
    }

    public static String readBody(HttpExchange exchange) throws IOException {
        try (InputStream is = exchange.getRequestBody()) {
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    public static Map<String, String> parseQueryParams(String rawQuery) {
        Map<String, String> map = new HashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return map;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                String key = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                String val = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                map.put(key, val);
            }
        }
        return map;
    }

    public static String escapeJson(String s) {
        if (s == null) return "";
        StringBuilder sb = new StringBuilder(s.length() + 16);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"': sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\b': sb.append("\\b"); break;
                case '\f': sb.append("\\f"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default:
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        return sb.toString();
    }

    public static String metadataToJson(Metadata m) {
        if (m == null) {
            return "{\"loaded\":false,\"availableCores\":" + Runtime.getRuntime().availableProcessors() + "}";
        }
        StringBuilder sb = new StringBuilder(512);
        sb.append("{");
        sb.append("\"loaded\":true,");
        sb.append("\"availableCores\":").append(Runtime.getRuntime().availableProcessors()).append(",");
        sb.append("\"datasetName\":\"").append(escapeJson(m.getDatasetName())).append("\",");
        sb.append("\"dataFilePath\":\"").append(escapeJson(m.getDataFilePath())).append("\",");
        sb.append("\"totalRecords\":").append(m.getTotalRecords()).append(",");
        sb.append("\"activeRecords\":").append(m.getActiveRecords()).append(",");
        sb.append("\"deletedRecords\":").append(m.getDeletedRecords()).append(",");
        sb.append("\"fragmentationPercent\":").append(Math.round(m.getFragmentationPercent() * 100.0) / 100.0).append(",");
        sb.append("\"dataFileSizeBytes\":").append(m.getDataFileSizeBytes()).append(",");
        sb.append("\"lastIndexedEpochMs\":").append(m.getLastIndexedEpochMs()).append(",");
        sb.append("\"lastPackedEpochMs\":").append(m.getLastPackedEpochMs()).append(",");

        sb.append("\"schema\":[");
        List<FieldSchema> schema = m.getSchema();
        for (int i = 0; i < schema.size(); i++) {
            if (i > 0) sb.append(',');
            FieldSchema f = schema.get(i);
            sb.append("{\"name\":\"").append(escapeJson(f.getName()))
              .append("\",\"type\":\"").append(f.getType().name())
              .append("\",\"indexable\":").append(f.isIndexable()).append("}");
        }
        sb.append("],\"indexes\":[");
        int idx = 0;
        for (Metadata.IndexInfo info : m.getIndexes().values()) {
            if (idx++ > 0) sb.append(',');
            sb.append("{\"fieldName\":\"").append(escapeJson(info.getFieldName()))
              .append("\",\"filePath\":\"").append(escapeJson(info.getFilePath()))
              .append("\",\"entryCount\":").append(info.getEntryCount())
              .append(",\"fileSizeBytes\":").append(info.getFileSizeBytes())
              .append(",\"upToDate\":").append(info.isUpToDate()).append("}");
        }
        sb.append("]}");
        return sb.toString();
    }

    public static String recordToJson(Record r, List<FieldSchema> schema) {
        StringBuilder sb = new StringBuilder(128);
        sb.append("{\"offset\":").append(r.getOffset())
          .append(",\"active\":").append(r.isActive())
          .append(",\"byteLength\":").append(r.getTotalByteLength())
          .append(",\"values\":[");
        Object[] vals = r.getValues();
        for (int i = 0; i < vals.length; i++) {
            if (i > 0) sb.append(',');
            Object v = vals[i];
            if (v == null) {
                sb.append("null");
            } else if (v instanceof Number) {
                sb.append(v);
            } else {
                sb.append('"').append(escapeJson(v.toString())).append('"');
            }
        }
        sb.append("]}");
        return sb.toString();
    }

    public static String benchmarkToJson(BenchmarkResult b) {
        return "{"
                + "\"operation\":\"" + escapeJson(b.getOperation()) + "\","
                + "\"strategy\":\"" + escapeJson(b.getStrategy()) + "\","
                + "\"threads\":" + b.getThreads() + ","
                + "\"executionTimeMs\":" + b.getExecutionTimeMs() + ","
                + "\"responseTimeMs\":" + b.getResponseTimeMs() + ","
                + "\"baselineT1Ms\":" + b.getBaselineT1Ms() + ","
                + "\"speedup\":" + b.getSpeedup() + ","
                + "\"efficiencyPercent\":" + b.getEfficiencyPercent() + ","
                + "\"ioThroughputMBs\":" + b.getIoThroughputMBs() + ","
                + "\"recordsProcessed\":" + b.getRecordsProcessed() + ","
                + "\"bytesBefore\":" + b.getBytesBefore() + ","
                + "\"bytesAfter\":" + b.getBytesAfter() + ","
                + "\"spaceRecoveredPercent\":" + b.getSpaceRecoveredPercent() + ","
                + "\"timestampEpochMs\":" + b.getTimestampEpochMs()
                + "}";
    }

    public static String benchmarkListToJson(List<BenchmarkResult> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append(benchmarkToJson(list.get(i)));
        }
        sb.append("]");
        return sb.toString();
    }
}
