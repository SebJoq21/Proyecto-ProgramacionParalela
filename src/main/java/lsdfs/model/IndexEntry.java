package lsdfs.model;

/**
 * Par ordenado (Valor_Campo, Offset_en_DATA) utilizado para construir archivos de indice binario.
 */
public class IndexEntry implements Comparable<IndexEntry> {

    private final Comparable<Object> key;
    private final long offset;

    @SuppressWarnings("unchecked")
    public IndexEntry(Comparable<?> key, long offset) {
        this.key = (Comparable<Object>) key;
        this.offset = offset;
    }

    public Comparable<?> getKey() {
        return key;
    }

    public long getOffset() {
        return offset;
    }

    @Override
    public int compareTo(IndexEntry other) {
        int cmp = this.key.compareTo(other.key);
        if (cmp != 0) {
            return cmp;
        }
        return Long.compare(this.offset, other.offset);
    }

    @Override
    public String toString() {
        return "IndexEntry{key=" + key + ", offset=" + offset + "}";
    }
}
