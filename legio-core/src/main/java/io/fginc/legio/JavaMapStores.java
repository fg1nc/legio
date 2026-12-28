package io.fginc.legio;

import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.MapLoader;
import io.fginc.legio.spi.MapStore;
import io.fginc.legio.spi.Serializer;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Calls the {@link MapLoader}s and {@link MapStore}s of the configuration on this member, turning
 * stored bytes into the map's keys and values with the node's {@link Serializer} ({@link StoredKeys}
 * for keys, affinities included). An encrypted map's store gets the stored bytes as they are: the
 * member has no key to open them.
 */
final class JavaMapStores implements Maps.Stores {

    private final LegioConfig config;
    private final Serializer serializer;

    JavaMapStores(LegioConfig config, Serializer serializer) {
        this.config = config;
        this.serializer = serializer;
    }

    @Override
    public Maps.Store of(String map) {
        MapConfig settings = config.mapConfig(map);
        MapStoreConfig store = settings.store();
        return store == null ? null : new Bound(store.implementation(), settings.encrypted());
    }

    /** One map's store, on stored bytes. */
    private final class Bound implements Maps.Store {
        private final MapLoader<Object, Object> loader;
        private final boolean raw;

        @SuppressWarnings("unchecked")
        Bound(MapLoader<?, ?> loader, boolean raw) {
            this.loader = (MapLoader<Object, Object>) loader;
            this.raw = raw;
        }

        private Object key(byte[] stored) {
            return raw ? stored : StoredKeys.decode(serializer, stored);
        }

        private byte[] storedKey(Object key) {
            return raw ? (byte[]) key : StoredKeys.encode(serializer, key);
        }

        private Object value(byte[] bytes) {
            return raw ? bytes : serializer.fromBytes(bytes);
        }

        private byte[] bytes(Object value) {
            return value == null ? null : raw ? (byte[]) value : serializer.toBytes(value);
        }

        private MapStore<Object, Object> writer() {
            return (MapStore<Object, Object>) loader;
        }

        @Override
        public byte[] load(byte[] key) throws Exception {
            return bytes(loader.load(key(key)));
        }

        @Override
        public List<byte[]> loadAll(List<byte[]> keys) throws Exception {
            List<Object> decoded = new ArrayList<>(keys.size());
            for (byte[] key : keys) {
                decoded.add(key(key));
            }
            Map<Object, Object> found = loader.loadAll(decoded);
            // matched by stored bytes: the store may give back equal keys that are other objects (byte[])
            Map<ByteBuffer, byte[]> byKey = new HashMap<>();
            if (found != null) {
                found.forEach((k, v) -> byKey.put(ByteBuffer.wrap(storedKey(k)), bytes(v)));
            }
            List<byte[]> values = new ArrayList<>(keys.size());
            for (byte[] key : keys) {
                values.add(byKey.get(ByteBuffer.wrap(key)));
            }
            return values;
        }

        @Override
        public List<byte[]> loadAllKeys() throws Exception {
            List<byte[]> keys = new ArrayList<>();
            Iterable<Object> all = loader.loadAllKeys();
            if (all != null) {
                for (Object key : all) {
                    keys.add(storedKey(key));
                }
            }
            return keys;
        }

        @Override
        public void store(byte[] key, byte[] value) throws Exception {
            writer().store(key(key), value(value));
        }

        @Override
        public void delete(byte[] key) throws Exception {
            writer().delete(key(key));
        }

        @Override
        public void storeAll(List<Maps.KeyValue> entries) throws Exception {
            Map<Object, Object> batch = new LinkedHashMap<>();
            for (Maps.KeyValue e : entries) {
                batch.put(key(e.key()), value(e.value()));
            }
            writer().storeAll(batch);
        }

        @Override
        public void deleteAll(List<byte[]> keys) throws Exception {
            List<Object> batch = new ArrayList<>(keys.size());
            for (byte[] key : keys) {
                batch.add(key(key));
            }
            writer().deleteAll(batch);
        }
    }
}
