package io.fginc.legio.dataset.api;

import io.fginc.legio.MemberContext;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Serializer;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * The stored partitions of cached datasets ({@link Dataset#cache()}), each cache in its own reserved
 * map {@value #PREFIX}{@code <id>}: an ordinary map, replicated to its backups like any other.
 *
 * <p><b>Layout.</b> Partition {@code p} of a cache is a few chunks of serialized elements (at most
 * {@value #CHUNK_BYTES} bytes each, so that no message gets large) and a manifest naming the run
 * that wrote them and their number. Every key of partition {@code p} is placed in the cluster's
 * partition {@code p} ({@link MemberContext#frame}): a stage reads the cache as a map, on the primary of
 * each partition, from its memory. A run writes its chunks first and its manifest last, so a manifest
 * always names complete chunks; a partition without a manifest, or missing a chunk, is not stored.
 * Each write waits for a majority of the copies ({@link Consistency#QUORUM}), so that, with a backup,
 * a stored partition survives the loss of a member even right after the task that wrote it; while a
 * majority cannot answer (a member just left), it goes to the primary alone, replicated in the
 * background.
 *
 * <p><b>Runs.</b> A partition computed twice (a retried task) is stored twice, under two run ids; the
 * last manifest written wins, and the chunks of the run it replaced are removed. Storing never fails
 * a job: a write that fails leaves the partition unstored, to be computed again by the next job.
 */
final class DatasetCache {

    private static final System.Logger LOG = System.getLogger(DatasetCache.class.getName());

    /** Prefix of the reserved maps of caches; the cache id follows. */
    static final String PREFIX = io.fginc.legio.dataset.api.Datasets.SERVICE.controlPrefix() + "cache.";

    /**
     * The caches unpersisted, by id, for a day: a task that stores a partition while its cache is
     * unpersisted finds it here once it wrote, and removes what it wrote.
     */
    static final String DROPPED = io.fginc.legio.dataset.api.Datasets.SERVICE.controlPrefix() + "dropped";

    /** How long an unpersisted cache is remembered for the tasks still storing it. */
    static final long DROPPED_TTL = Duration.ofDays(1).toMillis();

    /** Most bytes of serialized elements in one chunk, one map value. */
    static final int CHUNK_BYTES = 256 * 1024;

    private static final byte MANIFEST = 0;
    private static final byte CHUNK = 1;
    private static final byte ENTRY = 1;
    private static final byte VALUE = 0;

    /** How a job uses a cached dataset. */
    enum Use {
        /** Read its stored partitions. */
        READ,
        /** Compute it from its lineage and store its partitions on the way. */
        STORE,
        /** Compute it from its lineage only: it was unpersisted. */
        NONE
    }

    private final ServiceMaps maps;
    private final IntSupplier partitionCount;
    private final Supplier<String> runIds;
    /** Cluster partition → a placement hash that lands there; computed on first use. */
    private int[] hashes;

    DatasetCache(ServiceMaps maps, IntSupplier partitionCount, Supplier<String> runIds) {
        this.maps = maps;
        this.partitionCount = partitionCount;
        this.runIds = runIds;
    }

    /** The reserved map of cache {@code id}. */
    static String mapName(String id) {
        return PREFIX + id;
    }

    /** How many of the {@code partitions} partitions of cache {@code id} have a manifest now. */
    int storedPartitions(String id, int partitions) {
        List<byte[]> keys = new ArrayList<>(partitions);
        for (int p = 0; p < partitions; p++) {
            keys.add(manifestKey(p));
        }
        return Math.toIntExact(maps.countPresent(mapName(id), keys));
    }

    /** Whether every partition of cache {@code id} is stored; false when that cannot be read now. */
    boolean complete(String id, int partitions) {
        try {
            return storedPartitions(id, partitions) == partitions;
        } catch (RuntimeException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Cache " + id + " not checked, computing it again: "
                            + e.getClass().getSimpleName());
            return false;
        }
    }

    /**
     * Removes every stored partition of cache {@code id}. It is marked dropped first: a task still
     * storing one of its partitions writes either before the removal, or before it looks at the mark
     * and removes its own blocks.
     */
    void drop(String id) {
        byte[] key = droppedKey(id);
        byte[] mark = new byte[] {1};
        try {
            maps.set(Consistency.QUORUM, DROPPED, key, mark, DROPPED_TTL);
        } catch (LegioException e) {
            maps.set(null, DROPPED, key, mark, DROPPED_TTL);
        }
        maps.clear(mapName(id));
    }

    /** Whether cache {@code id} was unpersisted. */
    private boolean dropped(String id) {
        return maps.get(DROPPED, droppedKey(id)) != null;
    }

    private byte[] droppedKey(String id) {
        return key(Math.floorMod(id.hashCode(), partitionCount.getAsInt()), out -> out.writeUTF(id));
    }

    // --- writing ------------------------------------------------------------------------------

    /**
     * The code that stores a partition while a task computes it. Captured by a stage's pipeline: the
     * runtime binds it to its member's {@link DatasetCache} when it decodes the pipeline. Unbound, it
     * stores nothing.
     */
    static final class Writer implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String cache;
        private final transient DatasetCache store;

        Writer(String cache) {
            this(cache, null);
        }

        private Writer(String cache, DatasetCache store) {
            this.cache = cache;
            this.store = store;
        }

        /** This writer, storing into {@code store}. */
        Writer boundTo(DatasetCache store) {
            return new Writer(cache, store);
        }

        /** {@code elements}, unchanged, stored as partition {@code partition} once all are read. */
        Iterator<Object> storing(int partition, Iterator<Object> elements, Serializer serializer) {
            return store == null ? elements : store.new Storing(cache, partition, elements, serializer);
        }

        @Override
        public String toString() {
            return "cache " + cache;
        }
    }

    /** The elements of a partition, written chunk by chunk as they go by, then the manifest. */
    private final class Storing implements Iterator<Object> {
        private final String cache;
        private final String map;
        private final int partition;
        private final Iterator<Object> elements;
        private final Serializer serializer;
        private final String run = runIds.get();
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private DataOutputStream out = new DataOutputStream(buffer);
        private int inChunk;
        private int chunks;
        private long count;
        private boolean failed;
        private boolean ended;

        Storing(String cache, int partition, Iterator<Object> elements, Serializer serializer) {
            this.cache = cache;
            this.map = mapName(cache);
            this.partition = partition;
            this.elements = elements;
            this.serializer = serializer;
        }

        @Override
        public boolean hasNext() {
            boolean more = elements.hasNext();
            if (!more && !ended) {
                ended = true;
                end();
            }
            return more;
        }

        @Override
        public Object next() {
            Object element = elements.next();
            if (!failed) {
                encode(element);
                if (buffer.size() >= CHUNK_BYTES) {
                    flush();
                }
            }
            return element;
        }

        private void encode(Object element) {
            try {
                if (element instanceof Map.Entry<?, ?> e) {
                    out.writeByte(ENTRY);
                    writeBytes(out, StoredKeys.encode(serializer, e.getKey()));
                    writeBytes(out, serializer.toBytes(e.getValue()));
                } else {
                    out.writeByte(VALUE);
                    writeBytes(out, serializer.toBytes(element));
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            inChunk++;
            count++;
        }

        /** Writes the elements held as the next chunk. */
        private void flush() {
            if (failed || inChunk == 0) {
                return;
            }
            try {
                out.flush();
                byte[] chunk = framed(inChunk, buffer.toByteArray());
                put(map, chunkKey(partition, run, chunks), chunk);
                chunks++;
            } catch (IOException | RuntimeException e) {
                give(e);
            }
            buffer.reset();
            out = new DataOutputStream(buffer);
            inChunk = 0;
        }

        /** All elements went by: the last chunk, then the manifest; the replaced run's chunks go. */
        private void end() {
            flush();
            if (failed) {
                return;
            }
            try {
                byte[] key = manifestKey(partition);
                byte[] previous = maps.get(map, key);
                put(map, key, manifest(run, chunks, count));
                if (previous != null) {
                    Manifest old = Manifest.read(previous);
                    if (!old.run().equals(run) && old.chunks() > 0) {
                        List<byte[]> stale = new ArrayList<>(old.chunks());
                        for (int i = 0; i < old.chunks(); i++) {
                            stale.add(chunkKey(partition, old.run(), i));
                        }
                        maps.deleteAll(map, stale);
                    }
                }
                if (dropped(cache)) {
                    // Unpersisted while this task stored: the removal may have come before these writes.
                    List<byte[]> written = new ArrayList<>(chunks + 1);
                    for (int i = 0; i < chunks; i++) {
                        written.add(chunkKey(partition, run, i));
                    }
                    written.add(key);
                    maps.deleteAll(map, written);
                }
            } catch (IOException | RuntimeException e) {
                give(e);
            }
        }

        /**
         * Writes on a majority of the copies; when they cannot answer now (a member just left), on
         * the primary alone, which replicates in the background.
         */
        private void put(String map, byte[] key, byte[] value) {
            try {
                maps.set(Consistency.QUORUM, map, key, value, 0);
            } catch (LegioException e) {
                maps.set(null, map, key, value, 0);
            }
        }

        private void give(Exception e) {
            failed = true;
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Partition " + partition + " of cache " + cache + " not stored, computed again later: "
                            + e.getClass().getSimpleName());
        }
    }

    // --- reading ------------------------------------------------------------------------------

    /**
     * The elements of one stored partition, from the entries of the cache's map in the cluster
     * partition that holds it.
     *
     * @throws CacheMissingException when the partition is not stored completely
     */
    static Iterator<Object> read(String cache, Iterator<Record> entries, Serializer serializer) {
        Manifest manifest = null;
        Map<String, Map<Integer, byte[]>> runs = new HashMap<>();
        try {
            while (entries.hasNext()) {
                Record entry = entries.next();
                DataInputStream key = new BoundedInput(MemberContext.unframe(entry.key()));
                byte kind = key.readByte();
                key.readInt();
                if (kind == MANIFEST) {
                    manifest = Manifest.read(entry.value());
                } else {
                    String run = key.readUTF();
                    runs.computeIfAbsent(run, r -> new TreeMap<>()).put(key.readInt(), entry.value());
                }
            }
        } catch (IOException e) {
            throw new CacheMissingException(cache, "unreadable entry: " + e);
        }
        if (manifest == null) {
            throw new CacheMissingException(cache, "a partition is not stored");
        }
        Map<Integer, byte[]> chunks = runs.getOrDefault(manifest.run(), Map.of());
        List<byte[]> ordered = new ArrayList<>(manifest.chunks());
        for (int i = 0; i < manifest.chunks(); i++) {
            byte[] chunk = chunks.get(i);
            if (chunk == null) {
                throw new CacheMissingException(cache, "chunk " + i + " of a partition is missing");
            }
            ordered.add(chunk);
        }
        return new Elements(ordered.iterator(), serializer);
    }

    /** The elements of the chunks, decoded one chunk at a time. */
    private static final class Elements implements Iterator<Object> {
        private final Iterator<byte[]> chunks;
        private final Serializer serializer;
        private DataInputStream in;
        private int left;

        Elements(Iterator<byte[]> chunks, Serializer serializer) {
            this.chunks = chunks;
            this.serializer = serializer;
        }

        @Override
        public boolean hasNext() {
            try {
                while (left == 0 && chunks.hasNext()) {
                    in = new BoundedInput(chunks.next());
                    left = in.readInt();
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return left > 0;
        }

        @Override
        public Object next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            try {
                left--;
                if (in.readByte() == ENTRY) {
                    Object key = StoredKeys.decode(serializer, readBytes(in));
                    return new SimpleImmutableEntry<>(key, serializer.fromBytes(readBytes(in)));
                }
                return serializer.fromBytes(readBytes(in));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    // --- keys and values ----------------------------------------------------------------------

    private record Manifest(String run, int chunks, long count) {
        static Manifest read(byte[] bytes) throws IOException {
            DataInputStream in = new BoundedInput(bytes);
            return new Manifest(in.readUTF(), in.readInt(), in.readLong());
        }
    }

    private static byte[] manifest(String run, int chunks, long count) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeUTF(run);
            out.writeInt(chunks);
            out.writeLong(count);
        }
        return bytes.toByteArray();
    }

    private byte[] manifestKey(int partition) {
        return key(partition, out -> {
            out.writeByte(MANIFEST);
            out.writeInt(partition);
        });
    }

    private byte[] chunkKey(int partition, String run, int index) {
        return key(partition, out -> {
            out.writeByte(CHUNK);
            out.writeInt(partition);
            out.writeUTF(run);
            out.writeInt(index);
        });
    }

    private interface KeyWriter {
        void write(DataOutputStream out) throws IOException;
    }

    /** A key placed in the cluster's partition {@code partition}. */
    private byte[] key(int partition, KeyWriter body) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            body.write(out);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return MemberContext.frame(hashOf(partition), bytes.toByteArray());
    }

    /** A placement hash that puts a key in the cluster's partition {@code partition}. */
    private synchronized int hashOf(int partition) {
        if (hashes == null) {
            int count = partitionCount.getAsInt();
            int[] found = new int[count];
            Arrays.fill(found, -1);
            int missing = count;
            for (int h = 0; missing > 0; h++) {
                int p = maps.partitionOf(PREFIX, MemberContext.frame(h, new byte[0]));
                if (found[p] < 0) {
                    found[p] = h;
                    missing--;
                }
            }
            hashes = found;
        }
        return hashes[partition];
    }

    private static byte[] framed(int count, byte[] elements) {
        byte[] chunk = new byte[4 + elements.length];
        chunk[0] = (byte) (count >>> 24);
        chunk[1] = (byte) (count >>> 16);
        chunk[2] = (byte) (count >>> 8);
        chunk[3] = (byte) count;
        System.arraycopy(elements, 0, chunk, 4, elements.length);
        return chunk;
    }

    private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        byte[] bytes = new byte[BoundedInput.count(in, 1)];
        in.readFully(bytes);
        return bytes;
    }
}
