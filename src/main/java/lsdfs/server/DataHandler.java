package lsdfs.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import lsdfs.model.FieldSchema;
import lsdfs.model.Metadata;
import lsdfs.model.Record;
import lsdfs.storage.BinaryCodec;
import lsdfs.storage.DataFileManager;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Permite consultar, buscar por indice binario O(log N), insertar, actualizar y eliminar logicamente registros.
 * Endpoints:
 * - GET    /api/data?skip=0&limit=50&onlyActive=true
 * - GET    /api/data/search?field=<nombre>&value=<valor>&limit=50
 * - POST   /api/data                         (body: form-urlencoded con los campos del esquema)
 * - PUT    /api/data?offset=<offset>         (body: form-urlencoded con nuevos valores)
 * - DELETE /api/data?offset=<offset>         (borrado logico Flag=0 en O(1))
 * - POST   /api/data/delete-batch?percent=30 (marca un % de registros activos como eliminados para probar PACK)
 */
public class DataHandler implements HttpHandler {

    private final LsdfsHttpServer context;

    public DataHandler(LsdfsHttpServer context) {
        this.context = context;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        if (LsdfsHttpServer.handleCorsPreflight(exchange)) return;

        Metadata metadata = context.getCurrentMetadata();
        if (metadata == null) {
            LsdfsHttpServer.sendError(exchange, 400, "No hay ningun dataset real cargado todavia.");
            return;
        }

        String method = exchange.getRequestMethod().toUpperCase();
        String path = exchange.getRequestURI().getPath();
        Map<String, String> params = LsdfsHttpServer.parseQueryParams(exchange.getRequestURI().getRawQuery());

        try {
            if ("GET".equals(method) && path.endsWith("/search")) {
                handleSearch(exchange, params);
            } else if ("GET".equals(method)) {
                handleList(exchange, params);
            } else if ("POST".equals(method) && path.endsWith("/delete-batch")) {
                handleDeleteBatch(exchange, params);
            } else if ("POST".equals(method)) {
                handleInsert(exchange);
            } else if ("PUT".equals(method)) {
                handleUpdate(exchange, params);
            } else if ("DELETE".equals(method)) {
                handleDelete(exchange, params);
            } else {
                LsdfsHttpServer.sendError(exchange, 405, "Metodo no soportado: " + method);
            }
        } catch (IllegalArgumentException e) {
            LsdfsHttpServer.sendError(exchange, 400, e.getMessage());
        } catch (Exception e) {
            LsdfsHttpServer.sendError(exchange, 500, "Error en /api/data: " + e.getMessage());
        }
    }

    private void handleList(HttpExchange exchange, Map<String, String> params) throws IOException {
        int skip = parseIntOrDefault(params.get("skip"), 0);
        int limit = Math.min(200, Math.max(1, parseIntOrDefault(params.get("limit"), 50)));
        boolean onlyActive = !"false".equalsIgnoreCase(params.get("onlyActive"));

        context.getRwLock().readLock().lock();
        try {
            Metadata m = context.getCurrentMetadata();
            List<Record> records = context.getDataManager().listRecords(m.getSchema(), skip, limit, onlyActive);
            LsdfsHttpServer.sendJson(exchange, 200, recordsResponseJson(records, m.getSchema(), -1.0));
        } finally {
            context.getRwLock().readLock().unlock();
        }
    }

    private void handleSearch(HttpExchange exchange, Map<String, String> params) throws IOException {
        String fieldName = params.get("field");
        String valueStr = params.get("value");
        int limit = Math.min(200, Math.max(1, parseIntOrDefault(params.get("limit"), 50)));

        if (fieldName == null || valueStr == null) {
            LsdfsHttpServer.sendError(exchange, 400, "Se requieren los parametros 'field' y 'value'");
            return;
        }

        context.getRwLock().readLock().lock();
        try {
            Metadata m = context.getCurrentMetadata();
            int fieldIdx = m.getFieldIndex(fieldName);
            if (fieldIdx < 0) {
                LsdfsHttpServer.sendError(exchange, 400, "Campo no encontrado en el esquema: " + fieldName);
                return;
            }
            FieldSchema field = m.getSchema().get(fieldIdx);
            Comparable<?> targetKey = BinaryCodec.parseValue(valueStr, field.getType());

            long startNs = System.nanoTime();
            List<Long> offsets = context.getIndexManager().binarySearch(field, targetKey, limit);
            List<Record> records = new ArrayList<>(offsets.size());

            if (!offsets.isEmpty()) {
                try (FileChannel channel = FileChannel.open(
                        context.getDataManager().getDataFilePath(), StandardOpenOption.READ)) {
                    for (long offset : offsets) {
                        Record r = DataFileManager.readRecord(channel, offset, m.getSchema());
                        if (r.isActive()) {
                            records.add(r);
                        }
                    }
                }
            }
            double searchMs = Math.round(((System.nanoTime() - startNs) / 1_000_000.0) * 1000.0) / 1000.0;
            LsdfsHttpServer.sendJson(exchange, 200, recordsResponseJson(records, m.getSchema(), searchMs));
        } finally {
            context.getRwLock().readLock().unlock();
        }
    }

    private void handleInsert(HttpExchange exchange) throws IOException {
        Map<String, String> form = LsdfsHttpServer.parseQueryParams(LsdfsHttpServer.readBody(exchange));

        context.getRwLock().writeLock().lock();
        try {
            Metadata m = context.getCurrentMetadata();
            Object[] values = extractTypedValues(form, m.getSchema());
            long newOffset = context.getDataManager().appendRecord(values, m.getSchema());

            m.setTotalRecords(m.getTotalRecords() + 1);
            m.setActiveRecords(m.getActiveRecords() + 1);
            m.setDataFileSizeBytes(context.getDataManager().getFileSize());
            m.markAllIndexesStale();
            context.getMetadataManager().save(m);

            LsdfsHttpServer.sendJson(exchange, 201,
                    "{\"status\":\"inserted\",\"offset\":" + newOffset + "}");
        } finally {
            context.getRwLock().writeLock().unlock();
        }
    }

    private void handleUpdate(HttpExchange exchange, Map<String, String> params) throws IOException {
        String offsetStr = params.get("offset");
        if (offsetStr == null) {
            LsdfsHttpServer.sendError(exchange, 400, "Se requiere parametro 'offset'");
            return;
        }
        long oldOffset = Long.parseLong(offsetStr);
        Map<String, String> form = LsdfsHttpServer.parseQueryParams(LsdfsHttpServer.readBody(exchange));

        context.getRwLock().writeLock().lock();
        try {
            Metadata m = context.getCurrentMetadata();
            Object[] newValues = extractTypedValues(form, m.getSchema());
            long newOffset = context.getDataManager().updateRecord(oldOffset, newValues, m.getSchema());

            m.setTotalRecords(m.getTotalRecords() + 1);
            m.setDeletedRecords(m.getDeletedRecords() + 1);
            m.setDataFileSizeBytes(context.getDataManager().getFileSize());
            m.markAllIndexesStale();
            context.getMetadataManager().save(m);

            LsdfsHttpServer.sendJson(exchange, 200,
                    "{\"status\":\"updated\",\"oldOffset\":" + oldOffset + ",\"newOffset\":" + newOffset + "}");
        } finally {
            context.getRwLock().writeLock().unlock();
        }
    }

    private void handleDelete(HttpExchange exchange, Map<String, String> params) throws IOException {
        String offsetStr = params.get("offset");
        if (offsetStr == null) {
            LsdfsHttpServer.sendError(exchange, 400, "Se requiere parametro 'offset'");
            return;
        }
        long offset = Long.parseLong(offsetStr);

        context.getRwLock().writeLock().lock();
        try {
            Metadata m = context.getCurrentMetadata();
            boolean deleted = context.getDataManager().logicalDelete(offset);
            if (!deleted) {
                LsdfsHttpServer.sendError(exchange, 404, "El registro ya estaba eliminado");
                return;
            }
            m.setActiveRecords(Math.max(0, m.getActiveRecords() - 1));
            m.setDeletedRecords(m.getDeletedRecords() + 1);
            m.markAllIndexesStale();
            context.getMetadataManager().save(m);

            LsdfsHttpServer.sendJson(exchange, 200,
                    "{\"status\":\"deleted\",\"offset\":" + offset + "}");
        } finally {
            context.getRwLock().writeLock().unlock();
        }
    }

    private void handleDeleteBatch(HttpExchange exchange, Map<String, String> params) throws IOException {
        int percent = Math.min(90, Math.max(1, parseIntOrDefault(params.get("percent"), 30)));

        context.getRwLock().writeLock().lock();
        try {
            Metadata m = context.getCurrentMetadata();
            long targetDeletes = Math.max(1, (m.getActiveRecords() * percent) / 100);
            long step = Math.max(1, m.getActiveRecords() / targetDeletes);
            long deletedNow = 0L;

            try (FileChannel channel = FileChannel.open(
                    context.getDataManager().getDataFilePath(),
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE)) {
                long fileSize = channel.size();
                long pos = 0L;
                long activeSeen = 0L;
                ByteBuffer header = ByteBuffer.allocate(Record.HEADER_SIZE);
                ByteBuffer zero = ByteBuffer.wrap(new byte[]{0});

                while (pos < fileSize && deletedNow < targetDeletes) {
                    header.clear();
                    DataFileManager.readFully(channel, header, pos);
                    header.flip();
                    byte flag = header.get();
                    int payloadLen = header.getInt();

                    if (flag == 1) {
                        if (activeSeen % step == 0) {
                            zero.rewind();
                            DataFileManager.writeFully(channel, zero, pos);
                            deletedNow++;
                        }
                        activeSeen++;
                    }
                    pos += Record.HEADER_SIZE + (long) payloadLen;
                }
            }

            m.setActiveRecords(Math.max(0, m.getActiveRecords() - deletedNow));
            m.setDeletedRecords(m.getDeletedRecords() + deletedNow);
            m.markAllIndexesStale();
            context.getMetadataManager().save(m);

            LsdfsHttpServer.sendJson(exchange, 200,
                    "{\"status\":\"batch_deleted\",\"deletedCount\":" + deletedNow + "}");
        } finally {
            context.getRwLock().writeLock().unlock();
        }
    }

    private static Object[] extractTypedValues(Map<String, String> form, List<FieldSchema> schema) {
        Object[] values = new Object[schema.size()];
        for (int i = 0; i < schema.size(); i++) {
            FieldSchema field = schema.get(i);
            String raw = form.getOrDefault(field.getName(), "");
            values[i] = BinaryCodec.parseValue(raw, field.getType());
        }
        return values;
    }

    private static String recordsResponseJson(List<Record> records, List<FieldSchema> schema, double searchMs) {
        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"count\":").append(records.size());
        if (searchMs >= 0) {
            sb.append(",\"searchTimeMs\":").append(searchMs);
        }
        sb.append(",\"records\":[");
        for (int i = 0; i < records.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append(LsdfsHttpServer.recordToJson(records.get(i), schema));
        }
        sb.append("]}");
        return sb.toString();
    }

    private static int parseIntOrDefault(String raw, int def) {
        if (raw == null || raw.isEmpty()) return def;
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            return def;
        }
    }
}
