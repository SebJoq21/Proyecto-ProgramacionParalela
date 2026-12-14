package lsdfs.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import lsdfs.model.Metadata;

import java.io.IOException;

/**
 * Expone la METADATA completa del repositorio LSDFS para visualizarla en la app web.
 * Endpoint: GET /api/metadata
 */
public class MetadataHandler implements HttpHandler {

    private final LsdfsHttpServer context;

    public MetadataHandler(LsdfsHttpServer context) {
        this.context = context;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        if (LsdfsHttpServer.handleCorsPreflight(exchange)) return;

        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            LsdfsHttpServer.sendError(exchange, 405, "Solo se permite GET en /api/metadata");
            return;
        }

        context.getRwLock().readLock().lock();
        try {
            Metadata metadata = context.getCurrentMetadata();
            LsdfsHttpServer.sendJson(exchange, 200, LsdfsHttpServer.metadataToJson(metadata));
        } finally {
            context.getRwLock().readLock().unlock();
        }
    }
}
