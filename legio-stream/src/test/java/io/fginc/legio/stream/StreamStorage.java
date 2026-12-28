package io.fginc.legio.stream;

import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.Serializer;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/// Minimal in-memory store for deterministic races between registry writes and snapshot reads.
final class StreamStorage implements EngineHost.Maps, EngineHost.Registry, Serializer {
    private record Key(String map, ByteBuffer key) {}

    private final Map<Key, byte[]> data = new HashMap<>();
    private final Map<String, byte[]> registry = new HashMap<>();
    Consumer<String> beforeRead = name -> {};
    Runnable beforeDecision = () -> {};

    public byte[] toBytes(Object value) {
        return value instanceof String key ? key.getBytes(StandardCharsets.UTF_8) : (byte[]) value;
    }

    public Object fromBytes(byte[] bytes) {
        return bytes;
    }

    public byte[] get(String map, byte[] key) {
        beforeRead.accept(map);
        return data.get(new Key(map, ByteBuffer.wrap(key)));
    }

    public void set(String map, byte[] key, byte[] value, boolean quorum) {
        data.put(new Key(map, ByteBuffer.wrap(key)), value);
    }

    public void delete(String map, byte[] key) {
        data.remove(new Key(map, ByteBuffer.wrap(key)));
    }

    public byte[] read(String key) {
        return registry.get(key);
    }

    public boolean compareAndSet(String key, byte[] expected, byte[] value, boolean active) {
        Runnable decision = beforeDecision;
        beforeDecision = () -> {};
        decision.run();
        if (!Arrays.equals(expected, read(key))) return false;
        registry.put(key, value);
        return true;
    }

    public List<String> keys(boolean activeOnly) {
        throw new AssertionError();
    }

    public boolean putIfAbsent(String map, byte[] key, byte[] value) {
        throw new AssertionError();
    }

    public boolean replace(String map, byte[] key, byte[] expected, byte[] value) {
        throw new AssertionError();
    }

    public boolean remove(String map, byte[] key, byte[] expected) {
        throw new AssertionError();
    }

    public void deleteAll(String map, List<byte[]> keys) {
        throw new AssertionError();
    }

    public List<EngineHost.KeyValue> entries(String map) {
        throw new AssertionError();
    }

    public List<byte[]> keys(String map) {
        throw new AssertionError();
    }

    public List<byte[]> localKeys(String map) {
        throw new AssertionError();
    }
}
