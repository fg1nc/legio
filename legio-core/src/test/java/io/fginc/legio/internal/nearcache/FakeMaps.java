package io.fginc.legio.internal.nearcache;

import io.fginc.legio.MapStats;
import io.fginc.legio.Member;
import io.fginc.legio.QuorumException;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * One map in memory standing for the data layer: counts the operations that reach it, hands its
 * subscription sink to the test, and runs a hook while a read is out (to inject an invalidation
 * between the read and its answer). Partition of a key: its first byte modulo 4.
 */
final class FakeMaps implements Maps {

    final Map<ByteBuffer, byte[]> data = new HashMap<>();
    final List<MapOperation> operations = new ArrayList<>();
    final List<Consistency> levels = new ArrayList<>();
    EventSink sink;
    int subscriptions;
    boolean refuseSubscriptions;
    Runnable duringRead = () -> {};
    Runnable duringWrite = () -> {};
    /** Epoch of the primary that answers. */
    long epoch;

    long cacheMillis = Long.MAX_VALUE;
    /** Keeps the answers of the asynchronous operations until it completes. */
    CompletableFuture<Void> held;

    /** Whether this JVM sees the map's minimum cluster size; reads are refused without it. */
    volatile boolean quorum = true;

    private long timestamp;

    @Override
    public Result invoke(Consistency level, String map, byte[] key, MapOperation operation) {
        if (!quorum && operation.isRead()) {
            throw new QuorumException(map, 3, 1, true);
        }
        Result result;
        synchronized (this) {
            operations.add(operation);
            levels.add(level);
            ByteBuffer k = ByteBuffer.wrap(key.clone());
            byte[] value = data.get(k);
            MapOperation.Outcome outcome = operation.apply(
                    value == null ? null : new Versioned(value, timestamp, "test"),
                    new MapOperation.Stamp(++timestamp, "test"));
            if (outcome.written() != null) {
                if (outcome.written().removed()) {
                    data.remove(k);
                } else {
                    data.put(k, outcome.written().value());
                }
            }
            result = new Result(outcome.value(), outcome.flag(), epoch, cacheMillis);
        }
        if (operation.isRead()) {
            Runnable hook = duringRead;
            duringRead = () -> {};
            hook.run();
        } else {
            Runnable hook = duringWrite;
            duringWrite = () -> {};
            hook.run();
        }
        return result;
    }

    /** Stores a value as another member would: no invalidation unless the test sends one. */
    synchronized void putBehind(byte[] key, byte[] value) {
        data.put(ByteBuffer.wrap(key.clone()), value);
    }

    synchronized long reads() {
        return operations.stream().filter(MapOperation::isRead).count();
    }

    @Override
    public Subscription subscribe(String map, boolean local, boolean includeValues, EventSink sink) {
        if (refuseSubscriptions) {
            throw new LegioException("refused");
        }
        subscriptions++;
        this.sink = sink;
        return () -> this.sink = null;
    }

    @Override
    public List<KeyResult> invokeAll(Consistency level, String map, List<byte[]> keys, MapOperation operation) {
        List<KeyResult> results = new ArrayList<>();
        for (byte[] key : keys) {
            Result r = invoke(level, map, key, operation);
            results.add(new KeyResult(key, r.value(), r.flag()));
        }
        return results;
    }

    @Override
    public List<KeyResult> invokeOnEntries(Consistency level, String map, MapOperation operation) {
        List<byte[]> keys;
        synchronized (this) {
            keys = data.keySet().stream().map(ByteBuffer::array).toList();
        }
        return invokeAll(level, map, keys, operation);
    }

    @Override
    public long loadAll(String map) {
        return 0;
    }

    @Override
    public QueryResult query(String map, byte[] query) {
        return new QueryResult(List.of(), null);
    }

    @Override
    public synchronized long size(String map) {
        return data.size();
    }

    @Override
    public synchronized List<KeyValue> entries(String map) {
        List<KeyValue> all = new ArrayList<>();
        data.forEach((k, v) -> all.add(new KeyValue(k.array(), v)));
        return all;
    }

    @Override
    public synchronized void clear(String map) {
        data.clear();
    }

    @Override
    public MapStats localStats(String map) {
        return MapStats.EMPTY;
    }

    @Override
    public MapStats stats(String map) {
        return MapStats.EMPTY;
    }

    @Override
    public List<byte[]> localKeys(String map) {
        return List.of();
    }

    @Override
    public int partitionOf(String map, byte[] key) {
        return key[0] % 4;
    }

    @Override
    public boolean hasQuorum(String map) {
        return quorum;
    }

    @Override
    public Member primary(int partition) {
        return null;
    }

    @Override
    public CompletableFuture<Result> invokeAsync(
            Consistency level, String map, byte[] key, MapOperation operation) {
        CompletableFuture<Result> answer;
        try {
            answer = CompletableFuture.completedFuture(invoke(level, map, key, operation));
        } catch (LegioException failure) {
            answer = CompletableFuture.failedFuture(failure);
        }
        return held == null ? answer : answer.thenCombine(held, (result, released) -> result);
    }

    @Override
    public CompletableFuture<Void> setAllAsync(
            Consistency level, String map, List<KeyValue> entries) {
        setAll(level, map, entries);
        return held == null ? CompletableFuture.completedFuture(null) : held;
    }
}
