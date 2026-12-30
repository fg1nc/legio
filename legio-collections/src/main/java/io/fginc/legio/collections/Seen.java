package io.fginc.legio.collections;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Versioned;
import java.io.DataInput;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * What a copy of a counter held: for each process that changed it, the date of the last change. A process
 * dates its own changes in strictly increasing order and publishes its whole running total, so a copy that
 * holds a later date holds the earlier changes too.
 */
record Seen(Map<String, Long> dates) {
    private static final Seen NOTHING = new Seen(Map.of());

    /** Fewest encoded bytes of a process and its date. */
    private static final int ENTRY_BYTES = 2 + 8;

    static Seen of(Collection<Versioned> totals) {
        Map<String, Long> dates = new LinkedHashMap<>();
        for (Versioned total : totals) dates.put(total.writer(), total.timestamp());
        return new Seen(dates);
    }

    /**
     * @param gone whether the change of a process went with the destruction of the counter
     * @param held the version a copy holds for a process, or null
     */
    boolean heldBy(Predicate<String> gone, Function<String, Versioned> held) {
        for (var entry : dates.entrySet()) {
            if (gone.test(entry.getKey())) continue;
            Versioned total = held.apply(entry.getKey());
            if (total == null || total.timestamp() < entry.getValue()) return false;
        }
        return true;
    }

    /** Empty when nothing was seen. */
    String text() {
        if (dates.isEmpty()) return "";
        byte[] bytes = Codec.encode(out -> {
            out.writeInt(dates.size());
            for (var entry : dates.entrySet()) {
                out.writeUTF(entry.getKey());
                out.writeLong(entry.getValue());
            }
        });
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /** @throws IllegalArgumentException when {@link #text} did not produce it */
    static Seen parse(String text) {
        if (text.isEmpty()) return NOTHING;
        try {
            return Codec.decodeExact(Base64.getUrlDecoder().decode(text), Seen::read);
        } catch (IllegalArgumentException | UncheckedIOException invalid) {
            throw new IllegalArgumentException("Invalid observation", invalid);
        }
    }

    private static Seen read(DataInput in) throws IOException {
        int n = BoundedInput.count(in, ENTRY_BYTES);
        Map<String, Long> dates = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) dates.put(in.readUTF(), in.readLong());
        return new Seen(dates);
    }
}
