package io.fginc.legio.cp;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.TextEntries;
import java.io.UncheckedIOException;

/** A reference of the CP group, as text. Arguments are checked here, before anything is sent. */
final class RaftReference implements LegioReference<String> {
    private final String name;
    private final CpStructures structures;

    RaftReference(String name, CpStructures structures) {
        this.name = TextEntries.mapName(name);
        this.structures = structures;
        try {
            CpStructures.referenceQuery(name);
        } catch (UncheckedIOException tooLong) {
            throw new IllegalArgumentException("The name of the reference is too long", tooLong);
        }
    }

    @Override
    public String get() {
        return text(structures.getReference(name));
    }

    @Override
    public void set(String value) {
        structures.setReference(name, bytes(value));
    }

    @Override
    public String getAndSet(String value) {
        return text(structures.getAndSetReference(name, bytes(value)));
    }

    @Override
    public boolean compareAndSet(String expected, String update) {
        return structures.compareAndSetReference(name, bytes(expected), bytes(update));
    }

    private static byte[] bytes(String value) {
        return value == null ? null : TextEntries.reference(value).getBytes(UTF_8);
    }

    private static String text(byte[] value) {
        return value == null ? null : new String(value, UTF_8);
    }
}
