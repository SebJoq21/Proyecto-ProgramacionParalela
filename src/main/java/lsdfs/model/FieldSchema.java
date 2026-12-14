package lsdfs.model;

import java.util.Objects;

/**
 * Define el esquema de un campo dentro de un registro LSDFS.
 */
public class FieldSchema {

    public enum FieldType {
        STRING((byte) 0),
        INT((byte) 1),
        LONG((byte) 2),
        DOUBLE((byte) 3);

        private final byte code;

        FieldType(byte code) {
            this.code = code;
        }

        public byte getCode() {
            return code;
        }

        public static FieldType fromCode(byte code) {
            for (FieldType t : values()) {
                if (t.code == code) {
                    return t;
                }
            }
            throw new IllegalArgumentException("Tipo de campo desconocido: " + code);
        }
    }

    private final String name;
    private final FieldType type;
    private final boolean indexable;

    public FieldSchema(String name, FieldType type, boolean indexable) {
        this.name = Objects.requireNonNull(name, "name no puede ser nulo");
        this.type = Objects.requireNonNull(type, "type no puede ser nulo");
        this.indexable = indexable;
    }

    public String getName() {
        return name;
    }

    public FieldType getType() {
        return type;
    }

    public boolean isIndexable() {
        return indexable;
    }

    @Override
    public String toString() {
        return name + " (" + type + (indexable ? ", INDEXABLE" : "") + ")";
    }
}
