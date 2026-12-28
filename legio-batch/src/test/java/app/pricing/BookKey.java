package app.pricing;

import io.fginc.legio.AffinityKey;
import io.fginc.legio.batch.DurableBatch;
import java.io.Serializable;

/// A key stored beside the others of its book.
public record BookKey(String book, long id) implements AffinityKey, Serializable {
    @Override
    public Object affinityKey() {
        return book;
    }

    /// Reads one entry by key, then the whole copy.
    public record Lookup(String map) implements DurableBatch.Function<Long> {
        @Override
        public Long apply(long index, DurableBatch.Sources sources) {
            var source = sources.<BookKey, Long>map(map);
            long[] total = {source.get(new BookKey("fr", index))};
            source.forEach((key, value) -> total[0] += value);
            return source.get(new BookKey("absent", index)) == null ? total[0] : -1;
        }
    }
}
