package lsdfs.model;

import java.util.Arrays;

/**
 * Representa un registro de longitud variable almacenado en DATA.
 * Estructura en disco: [Flag_Activo (1B)] | [Longitud_Payload (4B)] | [Campos...]
 */
public class Record {

    public static final int HEADER_SIZE = 5; // 1 byte flag + 4 bytes longitud del payload

    private final long offset;
    private boolean active;
    private final int payloadLength;
    private final Object[] values;

    public Record(long offset, boolean active, int payloadLength, Object[] values) {
        this.offset = offset;
        this.active = active;
        this.payloadLength = payloadLength;
        this.values = values;
    }

    public long getOffset() {
        return offset;
    }

    public boolean isActive() {
        return active;
    }

    public void setActive(boolean active) {
        this.active = active;
    }

    public int getPayloadLength() {
        return payloadLength;
    }

    public int getTotalByteLength() {
        return HEADER_SIZE + payloadLength;
    }

    public Object[] getValues() {
        return values;
    }

    public Object getValue(int fieldIndex) {
        return values[fieldIndex];
    }

    @Override
    public String toString() {
        return "Record{offset=" + offset + ", active=" + active
                + ", bytes=" + getTotalByteLength()
                + ", values=" + Arrays.toString(values) + "}";
    }
}
