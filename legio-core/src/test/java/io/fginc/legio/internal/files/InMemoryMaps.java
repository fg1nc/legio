package io.fginc.legio.internal.files;

import io.fginc.legio.MapStats;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** {@link Maps} in one JVM map, every operation under one lock: the logic above the data layer without a cluster. */
public final class InMemoryMaps implements Maps {

    private final Map<String, Map<ByteBuffer, byte[]>> maps = new HashMap<>();
    private long timestamp;
    private Predicate<String> failing = map -> false;
    private long operationsLeft = Long.MAX_VALUE;
    private long scans;

    @Override
    public synchronized Result invoke(Consistency level, String map, byte[] key, MapOperation operation) {
        if (failing.test(map) || operationsLeft-- <= 0) {
            throw new io.fginc.legio.api.LegioException("injected failure on " + map);
        }
        Map<ByteBuffer, byte[]> m = maps.computeIfAbsent(map, n -> new HashMap<>());
        ByteBuffer k = ByteBuffer.wrap(key.clone());
        byte[] value = m.get(k);
        MapOperation.Outcome outcome = operation.apply(
                value == null ? null : new Versioned(value, timestamp, "test"),
                new MapOperation.Stamp(++timestamp, "test"));
        if (outcome.written() != null) {
            if (outcome.written().removed()) {
                m.remove(k);
            } else {
                m.put(k, outcome.written().value());
            }
        }
        return new Result(outcome.value(), outcome.flag());
    }

    /** File trees listen to nothing. */
    @Override
    public Subscription subscribe(String map, boolean local, boolean includeValues, EventSink sink) {
        throw new UnsupportedOperationException();
    }

    /** File trees run no batches. */
    @Override
    public List<KeyResult> invokeAll(Consistency level, String map, List<byte[]> keys, MapOperation operation) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<KeyResult> invokeOnEntries(Consistency level, String map, MapOperation operation) {
        throw new UnsupportedOperationException();
    }

    @Override
    public QueryResult query(String map, byte[] query) {
        throw new UnsupportedOperationException();
    }

    @Override
    public synchronized long size(String map) {
        return maps.getOrDefault(map, Map.of()).size();
    }

    @Override
    public synchronized List<KeyValue> entries(String map) {
        scans++;
        List<KeyValue> all = new ArrayList<>();
        maps.getOrDefault(map, Map.of()).forEach((k, v) -> all.add(new KeyValue(k.array(), v)));
        return all;
    }

    @Override
    public synchronized void clear(String map) {
        maps.remove(map);
    }

    /** Only the entry count: the file tree reads no statistics. */
    @Override
    public synchronized MapStats localStats(String map) {
        return new MapStats(size(map), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    }

    @Override
    public MapStats stats(String map) {
        return localStats(map);
    }

    /** The single node holds every key. */
    @Override
    public long loadAll(String map) {
        throw new UnsupportedOperationException("No external store in memory maps");
    }

    @Override
    public synchronized List<byte[]> localKeys(String map) {
        List<byte[]> keys = new ArrayList<>();
        maps.getOrDefault(map, Map.of()).keySet().forEach(k -> keys.add(k.array()));
        return keys;
    }

    /** A single partition, held by no member. */
    @Override
    public int partitionOf(String map, byte[] key) {
        return 0;
    }

    @Override
    public io.fginc.legio.Member primary(int partition) {
        return null;
    }

    @Override
    public boolean hasQuorum(String map) {
        return true;
    }

    /** Operations on maps matching {@code which} fail as an unreachable cluster would. */
    public synchronized void failOn(Predicate<String> which) {
        this.failing = which;
    }

    /**
     * After {@code operations} more single-key operations, every one fails, as if the node running
     * them had died: what it did so far stays, nothing after. {@code Long.MAX_VALUE} turns it off.
     */
    public synchronized void failAfter(long operations) {
        this.operationsLeft = operations;
    }

    /** Names of the maps holding at least one entry. */
    public synchronized List<String> mapNames() {
        return maps.entrySet().stream()
                .filter(e -> !e.getValue().isEmpty())
                .map(Map.Entry::getKey)
                .sorted()
                .toList();
    }

    /** How many times {@link #entries} scanned a map. */
    public synchronized long scans() {
        return scans;
    }

    @Override
    public java.util.concurrent.CompletableFuture<Result> invokeAsync(
            Consistency level, String map, byte[] key, MapOperation operation) {
        return java.util.concurrent.CompletableFuture.completedFuture(invoke(level, map, key, operation));
    }

    @Override
    public java.util.concurrent.CompletableFuture<Void> setAllAsync(
            Consistency level, String map, List<KeyValue> entries) {
        setAll(level, map, entries);
        return java.util.concurrent.CompletableFuture.completedFuture(null);
    }
}
