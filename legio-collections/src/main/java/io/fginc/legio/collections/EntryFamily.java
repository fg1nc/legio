package io.fginc.legio.collections;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.ServiceMaps;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.spi.ObjectFamily;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * The structures of one type kept in a reserved map, shared by all of them: one entry each, or several whose keys
 * start with the name ({@link #prefixed}).
 */
final class EntryFamily implements ObjectFamily {
    private final String type;
    private final ServiceMaps maps;
    private final String map;
    private final boolean prefixed;
    private final Function<byte[], Map<String, Long>> measures;
    private final List<String> companions;

    /**
     * @param prefixed   whether a structure has several entries, whose keys come from {@link #prefixed}
     * @param measures   those of a structure with one entry, from its value; not called otherwise
     * @param companions other maps whose entries, with prefixed keys, go with the structure
     */
    EntryFamily(
            String type,
            ServiceMaps maps,
            String map,
            boolean prefixed,
            Function<byte[], Map<String, Long>> measures,
            String... companions) {
        this.type = type;
        this.maps = maps;
        this.map = map;
        this.prefixed = prefixed;
        this.measures = measures;
        this.companions = List.of(companions);
        maps.holdsObjects(map, prefixed ? EntryFamily::owner : UnaryOperator.identity());
        for (String companion : companions) maps.holdsObjects(companion, EntryFamily::owner);
    }

    /** The key of an entry that belongs to {@code name}: the length of the name, the name, then the rest. */
    static byte[] prefixed(byte[] name, byte[] rest) {
        return ByteBuffer.allocate(Integer.BYTES + name.length + rest.length)
                .putInt(name.length)
                .put(name)
                .put(rest)
                .array();
    }

    private static byte[] owner(byte[] key) {
        return Arrays.copyOfRange(
                key, Integer.BYTES, Integer.BYTES + ByteBuffer.wrap(key).getInt());
    }

    @Override
    public String type() {
        return type;
    }

    @Override
    public Inventory inventory() {
        var objects = maps.dataObjects(map, null);
        return new Inventory(
                objects.complete(),
                objects.objects().stream()
                        .map(o -> new String(o.object(), UTF_8))
                        .toList());
    }

    @Override
    public Map<String, Long> cluster(String name) {
        byte[] object = name.getBytes(UTF_8);
        if (!prefixed) return measures.apply(maps.readData(map, object));
        var objects = maps.dataObjects(map, object);
        if (!objects.complete()) throw new LegioException("Some partitions did not answer");
        Map<String, Long> measured = new LinkedHashMap<>();
        measured.put(
                "keys",
                objects.objects().isEmpty() ? 0 : objects.objects().getFirst().entries());
        measured.put(
                "bytes",
                objects.objects().isEmpty() ? 0 : objects.objects().getFirst().bytes());
        return measured;
    }

    @Override
    public boolean destroy(String name) {
        byte[] object = name.getBytes(UTF_8);
        boolean existed = maps.destroyObject(map, object, prefixed);
        try {
            for (String companion : companions) existed |= maps.destroyObject(companion, object, true);
        } catch (LegioException refused) {
            throw new UnknownOutcomeException("Destroyed, but what belongs to it may be left: ask again", refused);
        }
        return existed;
    }
}
