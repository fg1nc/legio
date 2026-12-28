package io.fginc.legio.internal.node;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.engine.BinaryMaps;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import java.util.List;

/// Access to the reserved binary maps through the same encrypted client view as user maps.
public final class EngineBinaryMaps implements BinaryMaps {
    private final Maps maps;

    private final String namespace;

    public EngineBinaryMaps(Maps maps, io.fginc.legio.spi.ServiceDirectory.Capability service) {
        this.namespace = BinaryMaps.namespace(service);
        this.maps = maps;
    }

    private String check(String map) {
        if (!map.equals(namespace) && !map.startsWith(namespace + "/"))
            throw new IllegalArgumentException("Outside the " + namespace + " namespace");
        return map;
    }

    private static int scopeStart(String map) {
        if (!map.startsWith(PREFIX)) return -1;
        int slash = map.indexOf('/', PREFIX.length());
        return slash > PREFIX.length() ? slash + 1 : -1;
    }

    /// The scope selects storage and encryption policies without loading the engine.
    static String scopeOf(String map) {
        int start = scopeStart(map);
        if (start < 0) return null;
        int end = map.indexOf('/', start);
        return end > start ? map.substring(start, end) : null;
    }

    static boolean isBlockMap(String map) {
        if (!map.endsWith("/" + BLOCKS)) return false;
        int start = scopeStart(map);
        int end = map.length() - BLOCKS.length() - 1;
        return start >= 0 && end > start && map.indexOf('/', start) == end;
    }

    @Override
    public byte[] get(Consistency level, String map, byte[] key) {
        return maps.invoke(level, check(map), key, new MapOperation.Get()).value();
    }

    @Override
    public void set(Consistency level, String map, byte[] key, byte[] value) {
        maps.invoke(level, check(map), key, new MapOperation.Set(value, MapOperation.DEFAULT_TTL));
    }

    @Override
    public boolean delete(Consistency level, String map, byte[] key) {
        return maps.invoke(level, check(map), key, new MapOperation.Delete()).flag();
    }

    @Override
    public boolean compareAndSet(Consistency level, String map, byte[] key, byte[] expected, byte[] value) {
        MapOperation operation = expected == null
                ? new MapOperation.PutIfAbsent(value)
                : value == null ? new MapOperation.RemoveIf(expected) : new MapOperation.ReplaceIf(expected, value);
        return maps.invoke(level, check(map), key, operation).flag();
    }

    @Override
    public List<EngineHost.KeyValue> entries(String map) {
        return maps.entries(check(map)).stream()
                .map(kv -> new EngineHost.KeyValue(kv.key(), kv.value()))
                .toList();
    }

    @Override
    public long size(String map) {
        return maps.size(check(map));
    }

    @Override
    public Failure classify(LegioException failure) {
        if (failure instanceof Maps.SupersededException) return Failure.SUPERSEDED;
        if (failure instanceof UnknownOutcomeException
                || failure instanceof Maps.NotEnoughCopiesException n && !n.refused()) return Failure.UNCONFIRMED;
        return Failure.OTHER;
    }
}
