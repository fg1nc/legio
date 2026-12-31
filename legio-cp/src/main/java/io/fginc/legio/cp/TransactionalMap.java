package io.fginc.legio.cp;

import io.fginc.legio.CpConflictException;
import io.fginc.legio.CpMap;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.Serializer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

public final class TransactionalMap<K, V> extends CpMap<K, V> {
    private static final long MAX_BACKOFF_MILLIS = 50;
    private final CpMaps maps;
    private final Serializer serializer;

    public TransactionalMap(String name, CpMaps maps, Serializer serializer) {
        super(CpStructuresProtocol.checkedName(name));
        this.maps = maps;
        this.serializer = serializer;
    }

    @Override
    public V get(K key) {
        return decode(maps.read(List.of(key(key))).getFirst().value());
    }

    @Override
    public boolean containsKey(K key) {
        return maps.read(List.of(key(key))).getFirst().value() != null;
    }

    @Override
    public V put(K key, V value) {
        CpMaps.Write write = new CpMaps.Write(key(key), encode(value));
        return decode(
                maps.commit(Map.of(), Map.of(), List.of(write), true).previous().getFirst());
    }

    @Override
    public V putIfAbsent(K key, V value) {
        CpMaps.Key k = key(key);
        CpMaps.Outcome outcome = maps.commit(
                Map.of(), Collections.singletonMap(k, null), List.of(new CpMaps.Write(k, encode(value))), true);
        return decode(outcome.previous().getFirst());
    }

    @Override
    public void set(K key, V value) {
        maps.commit(Map.of(), Map.of(), List.of(new CpMaps.Write(key(key), encode(value))), false);
    }

    @Override
    public V remove(K key) {
        CpMaps.Write write = new CpMaps.Write(key(key), null);
        return decode(
                maps.commit(Map.of(), Map.of(), List.of(write), true).previous().getFirst());
    }

    @Override
    public void delete(K key) {
        maps.commit(Map.of(), Map.of(), List.of(new CpMaps.Write(key(key), null)), false);
    }

    @Override
    public boolean compareAndSet(K key, V expected, V value) {
        CpMaps.Key k = key(key);
        byte[] old = expected == null ? null : serializer.toBytes(expected);
        byte[] now = value == null ? null : serializer.toBytes(value);
        return maps.commit(Map.of(), Collections.singletonMap(k, old), List.of(new CpMaps.Write(k, now)), false)
                .committed();
    }

    @Override
    public int size() {
        return maps.size(name());
    }

    @Override
    public Set<K> keySet() {
        Set<K> keys = new LinkedHashSet<>();
        for (byte[] k : maps.keys(name())) {
            @SuppressWarnings("unchecked")
            K key = (K) serializer.fromBytes(k);
            keys.add(key);
        }
        return Collections.unmodifiableSet(keys);
    }

    @Override
    public void transact(Consumer<Transaction<K, V>> body) {
        Objects.requireNonNull(body, "body");
        transactAndGet(DEFAULT_ATTEMPTS, tx -> {
            body.accept(tx);
            return null;
        });
    }

    @Override
    public <R> R transactAndGet(Function<Transaction<K, V>, R> body) {
        return transactAndGet(DEFAULT_ATTEMPTS, body);
    }

    @Override
    public <R> R transactAndGet(int maxAttempts, Function<Transaction<K, V>, R> body) {
        Objects.requireNonNull(body, "body");
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1: " + maxAttempts);
        }
        for (int attempt = 1; ; attempt++) {
            State state = new State(maps);
            R result = body.apply(new View<>(state, this));
            if (state.commit()) {
                return result;
            }
            if (attempt == maxAttempts) {
                throw new CpConflictException(name(), maxAttempts);
            }
            pause(attempt);
        }
    }

    /** A random pause, longer after each attempt, so that conflicting writers drift apart. */
    private void pause(int attempt) {
        long bound = Math.min(1L << Math.min(attempt, 10), MAX_BACKOFF_MILLIS);
        long millis = Math.floorMod(maps.newId().hashCode(), bound) + 1;
        try {
            maps.scheduler().sleep(Duration.ofMillis(millis));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted between two attempts of a transaction on CP map " + name(), e);
        }
    }

    private CpMaps.Key key(Object key) {
        return new CpMaps.Key(name(), serializer.toBytes(Objects.requireNonNull(key, "key")));
    }

    private byte[] encode(V value) {
        return serializer.toBytes(Objects.requireNonNull(value, "value"));
    }

    @SuppressWarnings("unchecked")
    private V decode(byte[] bytes) {
        return bytes == null ? null : (V) serializer.fromBytes(bytes);
    }

    /** What one attempt of a transaction read and wrote, over every map it touched. */
    private static final class State {
        private final CpMaps maps;
        /** Versions read, by key. */
        private final Map<CpMaps.Key, Long> versions = new LinkedHashMap<>();
        /** Values read, by key; null for an absent key. */
        private final Map<CpMaps.Key, byte[]> read = new HashMap<>();
        /** Values written, by key, in the order first written; null removes. */
        private final Map<CpMaps.Key, byte[]> written = new LinkedHashMap<>();

        State(CpMaps maps) {
            this.maps = maps;
        }

        /** Fetches the keys not read nor written yet, in one read. */
        void fetch(List<CpMaps.Key> keys) {
            List<CpMaps.Key> missing = new ArrayList<>();
            for (CpMaps.Key k : keys) {
                if (!read.containsKey(k) && !written.containsKey(k) && !missing.contains(k)) {
                    missing.add(k);
                }
            }
            if (missing.isEmpty()) {
                return;
            }
            List<CpMaps.Versioned> values = maps.read(missing);
            for (int i = 0; i < missing.size(); i++) {
                versions.put(missing.get(i), values.get(i).version());
                read.put(missing.get(i), values.get(i).value());
            }
        }

        /** The value the transaction sees for {@code k}: its own write, else what it read. */
        byte[] value(CpMaps.Key k) {
            return written.containsKey(k) ? written.get(k) : read.get(k);
        }

        /** Applies the writes if nothing read changed; whether it did (a read-only one just checks). */
        boolean commit() {
            if (written.isEmpty()) {
                return versions.size() <= 1 || maps.unchanged(versions);
            }
            List<CpMaps.Write> writes = new ArrayList<>(written.size());
            written.forEach((k, v) -> writes.add(new CpMaps.Write(k, v)));
            return maps.commit(versions, Map.of(), writes, false).committed();
        }
    }

    private static final class View<K, V> extends Transaction<K, V> {
        private final State state;
        private final TransactionalMap<K, V> map;

        private View(State state, TransactionalMap<K, V> map) {
            this.state = state;
            this.map = map;
        }

        @Override
        public V get(K key) {
            CpMaps.Key k = map.key(key);
            state.fetch(List.of(k));
            return map.decode(state.value(k));
        }

        @Override
        public boolean containsKey(K key) {
            CpMaps.Key k = map.key(key);
            state.fetch(List.of(k));
            return state.value(k) != null;
        }

        @Override
        public Map<K, V> getAll(Collection<? extends K> keys) {
            // A collection need not return keys in the same order on two iterations.
            List<K> ordered = List.copyOf(keys);
            List<CpMaps.Key> refs = new ArrayList<>(ordered.size());
            for (K key : ordered) {
                refs.add(map.key(key));
            }
            state.fetch(refs);
            Map<K, V> values = new LinkedHashMap<>();
            int i = 0;
            for (K key : ordered) {
                byte[] v = state.value(refs.get(i++));
                if (v != null) {
                    values.put(key, map.decode(v));
                }
            }
            return values;
        }

        @Override
        public void put(K key, V value) {
            state.written.put(map.key(key), map.encode(value));
        }

        @Override
        public void remove(K key) {
            state.written.put(map.key(key), null);
        }

        @Override
        public <K2, V2> Transaction<K2, V2> on(CpMap<K2, V2> other) {
            if (!(other instanceof TransactionalMap<K2, V2> target) || target.maps != map.maps) {
                throw new IllegalArgumentException(
                        "CP map " + other.name() + " belongs to another member; get it from the same Legio instance");
            }
            return new View<>(state, target);
        }
    }
}
