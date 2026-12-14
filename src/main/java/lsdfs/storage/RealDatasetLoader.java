package lsdfs.storage;

import lsdfs.model.FieldSchema;
import lsdfs.model.Metadata;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Importa un dataset REAL en formato CSV hacia el repositorio binario LSDFS (DATA + METADATA).
 * Infiere automaticamente el esquema (tipos INT, LONG, DOUBLE, STRING) a partir del encabezado
 * y las primeras filas del CSV real. No genera datos sinteticos.
 */
public class RealDatasetLoader {

    private static final int SAMPLE_ROWS_FOR_TYPE_INFERENCE = 500;
    private static final int MAX_DEFAULT_INDEXABLE_COLUMNS = 4;

    private final DataFileManager dataFileManager;
    private final MetadataManager metadataManager;

    public RealDatasetLoader(DataFileManager dataFileManager, MetadataManager metadataManager) {
        this.dataFileManager = dataFileManager;
        this.metadataManager = metadataManager;
    }

    /**
     * Carga un archivo CSV real, infiere su esquema y construye registros.bin y registros.meta.
     */
    public Metadata loadFromCsv(Path csvPath) throws IOException {
        if (!Files.exists(csvPath)) {
            throw new IOException("No se encontro el dataset real en: " + csvPath);
        }

        List<FieldSchema> schema = inferSchema(csvPath);
        Path dataPath = dataFileManager.getDataFilePath();
        Files.createDirectories(dataPath.getParent());

        long totalRecords = 0L;
        long totalBytes = 0L;

        try (BufferedReader reader = Files.newBufferedReader(csvPath, StandardCharsets.UTF_8);
             OutputStream out = new BufferedOutputStream(Files.newOutputStream(dataPath), 256 * 1024)) {

            // Saltar cabecera y detectar delimitador (',', ';', '|', '\t')
            String headerLine = reader.readLine();
            if (headerLine == null) {
                throw new IOException("El archivo CSV esta vacio: " + csvPath);
            }
            char delimiter = detectDelimiter(headerLine);

            String line;
            while ((line = reader.readLine()) != null) {
                if (line.trim().isEmpty()) {
                    continue;
                }
                List<String> tokens = parseCsvLine(line, delimiter);
                Object[] values = new Object[schema.size()];
                for (int i = 0; i < schema.size(); i++) {
                    String raw = i < tokens.size() ? tokens.get(i) : "";
                    values[i] = safeParseValue(raw, schema.get(i).getType());
                }

                byte[] encoded = BinaryCodec.encodeRecord(true, values, schema);
                out.write(encoded);
                totalRecords++;
                totalBytes += encoded.length;
            }
            out.flush();
        }

        Metadata metadata = new Metadata(
                csvPath.getFileName().toString(),
                dataPath.toString(),
                schema
        );
        metadata.setTotalRecords(totalRecords);
        metadata.setActiveRecords(totalRecords);
        metadata.setDeletedRecords(0L);
        metadata.setDataFileSizeBytes(totalBytes);
        metadata.setLastIndexedEpochMs(0L);
        metadata.setLastPackedEpochMs(0L);

        metadataManager.save(metadata);
        return metadata;
    }

    /**
     * Infiere nombres y tipos de columna analizando la cabecera y las primeras N filas reales.
     */
    public List<FieldSchema> inferSchema(Path csvPath) throws IOException {
        try (BufferedReader reader = Files.newBufferedReader(csvPath, StandardCharsets.UTF_8)) {
            String headerLine = reader.readLine();
            if (headerLine == null) {
                throw new IOException("Archivo CSV vacio: " + csvPath);
            }
            // Eliminar BOM UTF-8 si existiera
            if (headerLine.startsWith("\uFEFF")) {
                headerLine = headerLine.substring(1);
            }

            char delimiter = detectDelimiter(headerLine);
            List<String> headers = parseCsvLine(headerLine, delimiter);
            int cols = headers.size();

            boolean[] canBeInt = new boolean[cols];
            boolean[] canBeLong = new boolean[cols];
            boolean[] canBeDouble = new boolean[cols];
            boolean[] hasNonEmpty = new boolean[cols];
            for (int i = 0; i < cols; i++) {
                canBeInt[i] = true;
                canBeLong[i] = true;
                canBeDouble[i] = true;
            }

            String line;
            int sampled = 0;
            while ((line = reader.readLine()) != null && sampled < SAMPLE_ROWS_FOR_TYPE_INFERENCE) {
                if (line.trim().isEmpty()) {
                    continue;
                }
                List<String> tokens = parseCsvLine(line, delimiter);
                for (int i = 0; i < cols; i++) {
                    String val = (i < tokens.size()) ? tokens.get(i).trim() : "";
                    if (val.isEmpty()) {
                        continue;
                    }
                    hasNonEmpty[i] = true;
                    if (canBeInt[i] && !isInteger(val)) {
                        canBeInt[i] = false;
                    }
                    if (canBeLong[i] && !isLong(val)) {
                        canBeLong[i] = false;
                    }
                    if (canBeDouble[i] && !isDouble(val)) {
                        canBeDouble[i] = false;
                    }
                }
                sampled++;
            }

            List<FieldSchema> schema = new ArrayList<>(cols);
            int indexableLimit = Math.min(cols, MAX_DEFAULT_INDEXABLE_COLUMNS);
            for (int i = 0; i < cols; i++) {
                String colName = headers.get(i).trim();
                if (colName.isEmpty()) {
                    colName = "col_" + i;
                }
                FieldSchema.FieldType type;
                if (!hasNonEmpty[i]) {
                    type = FieldSchema.FieldType.STRING;
                } else if (canBeInt[i]) {
                    type = FieldSchema.FieldType.INT;
                } else if (canBeLong[i]) {
                    type = FieldSchema.FieldType.LONG;
                } else if (canBeDouble[i]) {
                    type = FieldSchema.FieldType.DOUBLE;
                } else {
                    type = FieldSchema.FieldType.STRING;
                }
                boolean indexable = i < indexableLimit;
                schema.add(new FieldSchema(colName, type, indexable));
            }
            return schema;
        }
    }

    /**
     * Detecta automaticamente el delimitador de la cabecera CSV (',', ';', '|' o '\t').
     */
    public static char detectDelimiter(String headerLine) {
        char[] candidates = {',', ';', '|', '\t'};
        char best = ',';
        int bestCount = -1;
        for (char cand : candidates) {
            int count = 0;
            boolean inQuotes = false;
            for (int i = 0; i < headerLine.length(); i++) {
                char c = headerLine.charAt(i);
                if (c == '"') {
                    inQuotes = !inQuotes;
                } else if (!inQuotes && c == cand) {
                    count++;
                }
            }
            if (count > bestCount) {
                bestCount = count;
                best = cand;
            }
        }
        return best;
    }

    /**
     * Parser RFC-4180 sencillo para lineas CSV con delimitador configurable.
     */
    public static List<String> parseCsvLine(String line) {
        return parseCsvLine(line, ',');
    }

    public static List<String> parseCsvLine(String line, char delimiter) {
        List<String> result = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inQuotes) {
                if (c == '"') {
                    if (i + 1 < line.length() && line.charAt(i + 1) == '"') {
                        current.append('"');
                        i++;
                    } else {
                        inQuotes = false;
                    }
                } else {
                    current.append(c);
                }
            } else {
                if (c == '"') {
                    inQuotes = true;
                } else if (c == delimiter) {
                    result.add(current.toString());
                    current.setLength(0);
                } else {
                    current.append(c);
                }
            }
        }
        result.add(current.toString());
        return result;
    }

    private static Comparable<?> safeParseValue(String raw, FieldSchema.FieldType type) {
        try {
            return BinaryCodec.parseValue(raw, type);
        } catch (NumberFormatException e) {
            switch (type) {
                case INT:
                    return 0;
                case LONG:
                    return 0L;
                case DOUBLE:
                    return 0.0;
                default:
                    return raw == null ? "" : raw;
            }
        }
    }

    private static boolean isInteger(String s) {
        try {
            Integer.parseInt(s);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private static boolean isLong(String s) {
        try {
            Long.parseLong(s);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private static boolean isDouble(String s) {
        try {
            double d = Double.parseDouble(s);
            return !Double.isNaN(d) && !Double.isInfinite(d);
        } catch (NumberFormatException e) {
            return false;
        }
    }
}
