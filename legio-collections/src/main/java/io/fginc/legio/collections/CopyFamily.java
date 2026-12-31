package io.fginc.legio.collections;

import io.fginc.legio.ServiceMaps;
import io.fginc.legio.spi.ObjectFamily;
import java.util.Map;

/**
 * The structures of one type that every member keeps whole ({@link Replicas}). All their measures are local: they
 * describe the copy of the member asked.
 *
 * @param prefix  of their names in {@code replicas}
 * @param measure what the size of a structure is called
 */
record CopyFamily(String type, String prefix, String measure, ServiceMaps maps, Replicas replicas)
        implements ObjectFamily {
    @Override
    public Inventory inventory() {
        return new Inventory(true, replicas.names(prefix));
    }

    @Override
    public Map<String, Long> local(String name) {
        String structure = prefix + name;
        long size = prefix.equals(Counter.PREFIX) ? replicas.total(structure) : replicas.size(structure);
        return Map.of(measure, size, "listeners", (long) replicas.listeners(structure));
    }

    @Override
    public boolean destroy(String name) {
        maps.requireDestruction();
        replicas.activate();
        return replicas.destroy(prefix + name);
    }
}
