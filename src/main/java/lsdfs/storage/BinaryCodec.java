package lsdfs.storage;

import lsdfs.model.FieldSchema;
import lsdfs.model.Record;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Codificador y decodificador binario para registros de longitud variable en DATA.
 * Formato en disco:
 * [Flag_Activo (1B)] | [Longitud_Payload (4B)] | [Campo_1 | Campo_2 | ... | Campo_k]
 */
public final class BinaryCodec {

    private BinaryCodec() {
    }

    /**
     * Serializa un registro completo (cabecera + payload) en un arreglo de bytes.
     */
    public static byte[] encodeRecord(boolean active, Object[] values, List<FieldSchema> schema) throws IOException {
        if (values.length != schema.size()) {
            throw new IllegalArgumentException(
                    "Cantidad de valores (" + values.length + ") no coincide con el esquema (" + schema.size() + ")");
        }

        byte[] payload = encodePayload(values, schema);
        ByteBuffer buffer = ByteBuffer.allocate(Record.HEADER_SIZE + payload.length);
        buffer.put((byte) (active ? 1 : 0));
        buffer.putInt(payload.length);
        buffer.put(payload);
        return buffer.array();
    }

    /**
     * Serializa unicamente los campos (payload) de un registro.
     */
    public static byte[] encodePayload(Object[] values, List<FieldSchema> schema) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(128);
        DataOutputStream dos = new DataOutputStream(baos);

        for (int i = 0; i < schema.size(); i++) {
            FieldSchema field = schema.get(i);
            Object val = values[i];

            switch (field.getType()) {
                case INT:
                    dos.writeInt(val == null ? 0 : ((Number) val).intValue());
                    break;
                case LONG:
                    dos.writeLong(val == null ? 0L : ((Number) val).longValue());
                    break;
                case DOUBLE:
                    dos.writeDouble(val == null ? 0.0 : ((Number) val).doubleValue());
                    break;
                case STRING:
                    String s = val == null ? "" : val.toString();
                    byte[] utf = s.getBytes(StandardCharsets.UTF_8);
                    int len = Math.min(utf.length, 65535);
                    dos.writeShort(len);
                    dos.write(utf, 0, len);
                    break;
                default:
                    throw new IllegalStateException("Tipo no soportado: " + field.getType());
            }
        }
        dos.flush();
        return baos.toByteArray();
    }

    /**
     * Decodifica el payload de un registro a un arreglo de objetos segun el esquema.
     */
    public static Object[] decodePayload(byte[] payloadBytes, List<FieldSchema> schema) {
        ByteBuffer buf = ByteBuffer.wrap(payloadBytes);
        Object[] values = new Object[schema.size()];

        for (int i = 0; i < schema.size(); i++) {
            FieldSchema field = schema.get(i);
            switch (field.getType()) {
                case INT:
                    values[i] = buf.getInt();
                    break;
                case LONG:
                    values[i] = buf.getLong();
                    break;
                case DOUBLE:
                    values[i] = buf.getDouble();
                    break;
                case STRING:
                    int len = buf.getShort() & 0xFFFF;
                    byte[] strBytes = new byte[len];
                    buf.get(strBytes);
                    values[i] = new String(strBytes, StandardCharsets.UTF_8);
                    break;
                default:
                    throw new IllegalStateException("Tipo no soportado: " + field.getType());
            }
        }
        return values;
    }

    /**
     * Extrae un unico campo del payload sin decodificar los campos posteriores (optimizado para INDEX).
     */
    public static Comparable<?> extractField(byte[] payloadBytes, List<FieldSchema> schema, int targetFieldIndex) {
        ByteBuffer buf = ByteBuffer.wrap(payloadBytes);

        for (int i = 0; i <= targetFieldIndex; i++) {
            FieldSchema.FieldType type = schema.get(i).getType();
            if (i == targetFieldIndex) {
                switch (type) {
                    case INT:
                        return buf.getInt();
                    case LONG:
                        return buf.getLong();
                    case DOUBLE:
                        return buf.getDouble();
                    case STRING:
                        int len = buf.getShort() & 0xFFFF;
                        byte[] strBytes = new byte[len];
                        buf.get(strBytes);
                        return new String(strBytes, StandardCharsets.UTF_8);
                    default:
                        throw new IllegalStateException("Tipo no soportado: " + type);
                }
            } else {
                // Saltar campo rapidamente sin instanciar objetos
                switch (type) {
                    case INT:
                        buf.position(buf.position() + 4);
                        break;
                    case LONG:
                    case DOUBLE:
                        buf.position(buf.position() + 8);
                        break;
                    case STRING:
                        int len = buf.getShort() & 0xFFFF;
                        buf.position(buf.position() + len);
                        break;
                    default:
                        throw new IllegalStateException("Tipo no soportado: " + type);
                }
            }
        }
        throw new IllegalArgumentException("Indice de campo fuera de rango: " + targetFieldIndex);
    }

    /**
     * Convierte una cadena de texto (por ejemplo desde CSV o formulario web) al tipo definido en el esquema.
     */
    public static Comparable<?> parseValue(String raw, FieldSchema.FieldType type) {
        String trimmed = raw == null ? "" : raw.trim();
        switch (type) {
            case INT:
                if (trimmed.isEmpty()) return 0;
                return Integer.parseInt(trimmed);
            case LONG:
                if (trimmed.isEmpty()) return 0L;
                return Long.parseLong(trimmed);
            case DOUBLE:
                if (trimmed.isEmpty()) return 0.0;
                return Double.parseDouble(trimmed);
            case STRING:
                return trimmed;
            default:
                throw new IllegalStateException("Tipo no soportado: " + type);
        }
    }
}
