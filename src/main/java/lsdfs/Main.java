package lsdfs;

import lsdfs.metrics.MetricsCollector;
import lsdfs.model.Metadata;
import lsdfs.server.LsdfsHttpServer;
import lsdfs.storage.DataFileManager;
import lsdfs.storage.IndexFileManager;
import lsdfs.storage.MetadataManager;
import lsdfs.storage.RealDatasetLoader;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Punto de entrada del servidor LSDFS en Java puro (sin frameworks).
 * Uso: java -cp out lsdfs.Main [puerto] [directorio_base]
 */
public class Main {

    public static void main(String[] args) throws IOException {
        int port = resolvePort(args);
        Path baseDir = resolveBaseDir(args);

        Path webDir = baseDir.resolve("web");
        Path datasetDir = baseDir.resolve("dataset");
        Path dataFile = baseDir.resolve("storage").resolve("data").resolve("registros.bin");
        Path metaFile = baseDir.resolve("storage").resolve("metadata").resolve("registros.meta");
        Path indexesDir = baseDir.resolve("storage").resolve("indexes");

        DataFileManager dataManager = new DataFileManager(dataFile);
        MetadataManager metadataManager = new MetadataManager(metaFile);
        IndexFileManager indexManager = new IndexFileManager(indexesDir);
        RealDatasetLoader loader = new RealDatasetLoader(dataManager, metadataManager);
        MetricsCollector metricsCollector = new MetricsCollector();

        Metadata metadata = null;
        if (metadataManager.exists() && dataManager.exists()) {
            metadata = metadataManager.load();
            System.out.println("[LSDFS] Metadata existente cargada: " + metadata.getDatasetName()
                    + " (" + metadata.getActiveRecords() + " activos / " + metadata.getTotalRecords() + " totales)");
        } else {
            Optional<Path> firstCsv = findFirstCsv(datasetDir);
            if (firstCsv.isPresent()) {
                System.out.println("[LSDFS] Importando dataset real: " + firstCsv.get().getFileName() + " ...");
                long t0 = System.nanoTime();
                metadata = loader.loadFromCsv(firstCsv.get());
                double ms = (System.nanoTime() - t0) / 1_000_000.0;
                System.out.printf("[LSDFS] Importacion completada: %d registros (%.2f ms)%n",
                        metadata.getTotalRecords(), ms);
            } else {
                System.out.println("[LSDFS] Aviso: No se encontro ningun archivo .csv en " + datasetDir.toAbsolutePath());
                System.out.println("[LSDFS] Coloca un dataset real .csv en 'dataset/' y cargalo desde la interfaz web.");
            }
        }

        LsdfsHttpServer server = new LsdfsHttpServer(
                port,
                webDir,
                datasetDir,
                dataManager,
                metadataManager,
                indexManager,
                loader,
                metricsCollector,
                metadata
        );

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n[LSDFS] Deteniendo servidor...");
            server.stop();
        }));

        server.start();
        System.out.println("============================================================");
        System.out.println("  LSDFS Cloud Engine (Java Puro - Sin Frameworks)");
        System.out.println("  URL: http://localhost:" + port);
        System.out.println("  Nucleos vCPU disponibles: " + Runtime.getRuntime().availableProcessors());
        System.out.println("============================================================");
    }

    private static int resolvePort(String[] args) {
        if (args.length >= 1) {
            return Integer.parseInt(args[0]);
        }
        String envPort = System.getenv("PORT");
        if (envPort != null && !envPort.isEmpty()) {
            return Integer.parseInt(envPort);
        }
        return 8080;
    }

    private static Path resolveBaseDir(String[] args) {
        if (args.length >= 2) {
            return Paths.get(args[1]).toAbsolutePath().normalize();
        }
        String envBase = System.getenv("LSDFS_BASE_DIR");
        if (envBase != null && !envBase.isEmpty()) {
            return Paths.get(envBase).toAbsolutePath().normalize();
        }
        return Paths.get(".").toAbsolutePath().normalize();
    }

    private static Optional<Path> findFirstCsv(Path datasetDir) throws IOException {
        if (!Files.exists(datasetDir)) {
            return Optional.empty();
        }
        try (Stream<Path> stream = Files.list(datasetDir)) {
            return stream
                    .filter(p -> Files.isRegularFile(p) && p.getFileName().toString().toLowerCase().endsWith(".csv"))
                    .sorted()
                    .findFirst();
        }
    }
}
