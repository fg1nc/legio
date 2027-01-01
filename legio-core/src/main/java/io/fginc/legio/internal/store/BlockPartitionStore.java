package io.fginc.legio.internal.store;

import io.fginc.legio.spi.BlockStore;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * A {@link PartitionStore} that keeps the values of some maps, the block maps of file trees, in a
 * {@link BlockStore}, and everything else in the store it wraps.
 *
 * <p>For a block map entry, the wrapped store holds the version (timestamp, writer, expiry) and a
 * 37-byte reference: a tag, the value length and its SHA-256. The block store holds the bytes under
 * an id derived from the map and the key, with a header repeating map, key, version and digest, so
 * that {@link #recover} rebuilds the references after a restart without reading the data.
 *
 * <p>The rest of the node sees plain entries: {@link #get} and the scans read the bytes back.
 * {@link #forEachVersion} does not: comparisons of copies and statistics use the digest kept in
 * the reference. A block that cannot be read back (damaged, missing) is reported, and the entry
 * is forgotten on this node, as if it had never been stored: reads repair it from another copy, and
 * so does the periodic comparison of copies.
 *
 * <p>Thread-safety follows the {@link PartitionStore} contract: one call per partition at a time.
 */
public final class BlockPartitionStore implements PartitionStore {

    private static final System.Logger LOG = System.getLogger(BlockPartitionStore.class.getName());

    private static final byte REFERENCE = 'B';
    private static final int REFERENCE_BYTES = 1 + 4 + EntryVersion.DIGEST_BYTES;
    private static final byte HEADER_VERSION = 1;

    private final PartitionStore entries;
    private final BlockStore blocks;
    private final Predicate<String> blockMap;
    private final AtomicLong damaged = new AtomicLong();

    /**
     * @param entries  keeps every entry, with a reference in place of a block's bytes
     * @param blocks   keeps the bytes of the blocks
     * @param blockMap which maps keep their values in {@code blocks}
     */
    public BlockPartitionStore(PartitionStore entries, BlockStore blocks, Predicate<String> blockMap) {
        this.entries = entries;
        this.blocks = blocks;
        this.blockMap = blockMap;
    }

    /**
     * Rebuilds the entries of the blocks found in the block store: call once, on an empty store,
     * before the node serves. A block whose header cannot be decoded is skipped.
     *
     * @return the number of blocks found
     */
    public int recover(int partitionCount) {
        int[] found = {0};
        for (int p = 0; p < partitionCount; p++) {
            int partition = p;
            try {
                blocks.headers(partition, (id, header) -> {
                    Header h;
                    try {
                        h = Header.decode(header);
                    } catch (IOException | RuntimeException e) {
                        LOG.log(System.Logger.Level.WARNING, "Unreadable header of block " + id + ", skipped", e);
                        return;
                    }
                    if (!blockMap.test(h.map()) || !id.equals(idOf(h.map(), h.key()))) {
                        LOG.log(System.Logger.Level.WARNING, () -> "Block " + id + " belongs to no block map, skipped");
                        return;
                    }
                    Versioned current = entries.get(partition, h.map(), h.key());
                    Versioned restored =
                            new Versioned(reference(h.length(), h.digest()), h.timestamp(), h.writer(), h.expiry());
                    if (current == null || restored.supersedes(current)) {
                        entries.put(partition, h.map(), h.key(), restored);
                    }
                    found[0]++;
                });
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot read the blocks of partition " + p, e);
            }
        }
        return found[0];
    }

    /** Blocks found damaged or missing since the node started. */
    public long damagedBlocks() {
        return damaged.get();
    }

    /** The block store under this one. */
    public BlockStore blocks() {
        return blocks;
    }

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        Versioned stored = entries.get(partition, map, key);
        if (stored == null || stored.removed() || !blockMap.test(map)) {
            return stored;
        }
        return resolve(partition, map, key, stored);
    }

    /** A block's length and digest come from its reference: it is not read. */
    @Override
    public EntryVersion version(int partition, String map, byte[] key) {
        if (!blockMap.test(map)) return entries.version(partition, map, key);
        Versioned stored = entries.get(partition, map, key);
        if (stored == null) return null;
        StoredEntry entry = new StoredEntry(map, key, stored);
        return stored.removed() ? EntryVersion.of(entry) : blockVersion(entry);
    }

    /** The version with its bytes read back; {@code null} (and the entry forgotten) when they cannot be. */
    private Versioned resolve(int partition, String map, byte[] key, Versioned stored) {
        byte[] reference = stored.value();
        int length = ByteBuffer.wrap(reference, 1, 4).getInt();
        String problem;
        try {
            byte[] data = blocks.read(partition, idOf(map, key));
            if (data != null && data.length == length) {
                return new Versioned(data, stored.timestamp(), stored.writer(), stored.expiry());
            }
            problem = data == null ? "missing" : "has " + data.length + " bytes, " + length + " expected";
        } catch (IOException e) {
            problem = e.getMessage();
        }
        damaged.incrementAndGet();
        String reason = problem;
        LOG.log(
                System.Logger.Level.WARNING,
                () -> "Block of " + map + " in partition " + partition + " unreadable on this node (" + reason
                        + "): dropped here, another copy will restore it");
        entries.remove(partition, map, key);
        return null;
    }

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        if (!blockMap.test(map)) {
            entries.put(partition, map, key, value);
            return;
        }
        Versioned previous = entries.get(partition, map, key);
        String id = idOf(map, key);
        try {
            if (value.removed()) {
                entries.put(partition, map, key, value);
                if (previous != null && !previous.removed()) {
                    blocks.delete(partition, id);
                }
                return;
            }
            byte[] digest = sha256(value.value());
            byte[] reference = reference(value.value().length, digest);
            boolean sameBlock = previous != null
                    && !previous.removed()
                    && previous.timestamp() == value.timestamp()
                    && previous.writer().equals(value.writer())
                    && previous.expiry().equals(value.expiry())
                    && Arrays.equals(previous.value(), reference);
            if (!sameBlock) {
                Header header = new Header(
                        map, key, value.timestamp(), value.writer(), value.expiry(), value.value().length, digest);
                blocks.write(partition, id, header.encode(), value.value());
            }
            entries.put(
                    partition, map, key, new Versioned(reference, value.timestamp(), value.writer(), value.expiry()));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot store a block of " + map + ": " + e.getMessage(), e);
        }
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        List<StoredEntry> all = new ArrayList<>();
        entries.forEach(partition, all::add);
        for (StoredEntry e : all) {
            StoredEntry resolved = resolve(partition, e);
            if (resolved != null) {
                action.accept(resolved);
            }
        }
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        List<StoredEntry> all = new ArrayList<>();
        entries.forEach(partition, map, all::add);
        for (StoredEntry e : all) {
            StoredEntry resolved = resolve(partition, e);
            if (resolved != null) {
                action.accept(resolved);
            }
        }
    }

    private StoredEntry resolve(int partition, StoredEntry e) {
        if (e.value().removed() || !blockMap.test(e.map())) {
            return e;
        }
        Versioned v = resolve(partition, e.map(), e.key(), e.value());
        return v == null ? null : new StoredEntry(e.map(), e.key(), v);
    }

    /**
     * Versions only: a block's bytes are not read, its length and digest come from its reference.
     * The other entries come from the inner store's own version scan, which does not read the values
     * of a store that keeps them away from the heap.
     */
    @Override
    public void forEachVersion(int partition, Consumer<EntryVersion> action) {
        List<EntryVersion> plain = new ArrayList<>();
        entries.forEachVersion(partition, v -> {
            if (v.removed() || !blockMap.test(v.map())) {
                plain.add(v);
            }
        });
        plain.forEach(action);
        for (String map : entries.maps(partition)) {
            if (blockMap.test(map)) {
                List<StoredEntry> referenced = new ArrayList<>();
                entries.forEach(partition, map, e -> {
                    if (!e.value().removed()) {
                        referenced.add(e);
                    }
                });
                referenced.forEach(e -> action.accept(blockVersion(e)));
            }
        }
    }

    /**
     * The inner store's pass; a live block's length and digest come from its reference, read from the
     * inner store, never from the block.
     */
    @Override
    public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
        if (!blockMap.test(map)) {
            return entries.forEachVersion(partition, map, cursor, limit, action);
        }
        List<EntryVersion> versions = new ArrayList<>();
        long next = entries.forEachVersion(partition, map, cursor, limit, versions::add);
        for (EntryVersion v : versions) {
            Versioned reference = v.removed() ? null : entries.get(partition, map, v.key());
            action.accept(
                    reference == null || reference.removed()
                            ? v
                            : blockVersion(new StoredEntry(map, v.key(), reference)));
        }
        return next;
    }

    /** The version of a live block entry, from its reference. */
    private static EntryVersion blockVersion(StoredEntry e) {
        Versioned v = e.value();
        byte[] reference = v.value();
        return new EntryVersion(
                e.map(),
                e.key(),
                v.timestamp(),
                v.writer(),
                v.expiry(),
                false,
                ByteBuffer.wrap(reference, 1, 4).getInt(),
                Arrays.copyOfRange(reference, 5, REFERENCE_BYTES));
    }

    /** The versions of the live blocks of the partition, from their references: nothing is read. */
    public List<EntryVersion> blockVersions(int partition) {
        List<EntryVersion> versions = new ArrayList<>();
        forEachVersion(partition, v -> {
            if (!v.removed() && blockMap.test(v.map())) {
                versions.add(v);
            }
        });
        return versions;
    }

    /** Reads every block of the partition for the filter: prefer {@link #forEachVersion} and {@link #remove}. */
    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        List<StoredEntry> doomed = new ArrayList<>();
        forEach(partition, e -> {
            if (filter.test(e)) {
                doomed.add(e);
            }
        });
        for (StoredEntry e : doomed) {
            remove(partition, e.map(), e.key());
        }
    }

    @Override
    public void remove(int partition, String map, byte[] key) {
        Versioned previous = entries.get(partition, map, key);
        entries.remove(partition, map, key);
        if (previous != null && !previous.removed() && blockMap.test(map)) {
            deleteBlock(partition, map, key);
        }
    }

    @Override
    public Set<String> maps(int partition) {
        return entries.maps(partition);
    }

    @Override
    public void removeMap(int partition, String map) {
        if (blockMap.test(map)) {
            List<byte[]> keys = new ArrayList<>();
            entries.forEach(partition, map, e -> {
                if (!e.value().removed()) {
                    keys.add(e.key());
                }
            });
            keys.forEach(key -> deleteBlock(partition, map, key));
        }
        entries.removeMap(partition, map);
    }

    private void deleteBlock(int partition, String map, byte[] key) {
        try {
            blocks.delete(partition, idOf(map, key));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot delete a block of " + map + ": " + e.getMessage(), e);
        }
    }

    /**
     * Forgets the blocks of the partition and the entries of the block maps that point at them;
     * the entries of every other map stay. For a node whose blocks are too old to be trusted.
     */
    public void discardBlocks(int partition) {
        for (String map : List.copyOf(entries.maps(partition))) {
            if (blockMap.test(map)) {
                entries.removeMap(partition, map);
            }
        }
        try {
            blocks.clear(partition);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot delete the blocks of partition " + partition, e);
        }
    }

    @Override
    public void clear(int partition) {
        entries.clear(partition);
        try {
            blocks.clear(partition);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot delete the blocks of partition " + partition, e);
        }
    }

    @Override
    public void inBatch(int partition, Runnable writes) {
        entries.inBatch(partition, writes);
    }

    @Override
    public CompletableFuture<Void> inGroup(int partition, String map, byte[] key, Runnable writes) {
        return entries.inGroup(partition, map, key, writes);
    }

    @Override
    public boolean isEmpty(int partition) {
        return entries.isEmpty(partition);
    }

    @Override
    public void touch(int partition, String map, byte[] key, long millis) {
        entries.touch(partition, map, key, millis);
    }

    @Override
    public EntryAccess access(int partition, String map, byte[] key) {
        return entries.access(partition, map, key);
    }

    @Override
    public int liveCount(int partition, String map) {
        return entries.liveCount(partition, map);
    }

    @Override
    public int expiringCount(int partition, String map) {
        return entries.expiringCount(partition, map);
    }

    @Override
    public int removedCount(int partition, String map) {
        return entries.removedCount(partition, map);
    }

    /** A block counts for its length, read from its reference: no block is read. */
    @Override
    public long liveBytes(int partition, String map) {
        if (!blockMap.test(map)) {
            return entries.liveBytes(partition, map);
        }
        long[] bytes = {0};
        entries.forEach(partition, map, e -> {
            if (!e.value().removed()) {
                bytes[0] += e.key().length
                        + ByteBuffer.wrap(e.value().value(), 1, 4).getInt();
            }
        });
        return bytes[0];
    }

    /** Heap taken: a block counts for its reference only. */
    @Override
    public long estimatedBytes(int partition, String map) {
        return entries.estimatedBytes(partition, map);
    }

    @Override
    public List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random) {
        List<StoredEntry> picked = new ArrayList<>();
        for (StoredEntry e : entries.sample(partition, map, count, random)) {
            StoredEntry resolved = resolve(partition, e);
            if (resolved != null) {
                picked.add(resolved);
            }
        }
        return picked;
    }

    // --- encoding -----------------------------------------------------------------------------

    /** The block id of an entry: SHA-256 of the map name and key, in hexadecimal. */
    static String idOf(String map, byte[] key) {
        MessageDigest sha = sha();
        sha.update(map.getBytes(StandardCharsets.UTF_8));
        sha.update((byte) 0);
        sha.update(key);
        return HexFormat.of().formatHex(sha.digest());
    }

    private static byte[] reference(int length, byte[] digest) {
        return ByteBuffer.allocate(REFERENCE_BYTES)
                .put(REFERENCE)
                .putInt(length)
                .put(digest)
                .array();
    }

    static byte[] sha256(byte[] bytes) {
        return sha().digest(bytes);
    }

    private static MessageDigest sha() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is part of every JDK", e);
        }
    }

    /** What a block file says of its entry, so that a restarted node finds it again. */
    record Header(String map, byte[] key, long timestamp, String writer, Expiry expiry, int length, byte[] digest) {

        byte[] encode() {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(128 + key.length);
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeByte(HEADER_VERSION);
                out.writeUTF(map);
                out.writeInt(key.length);
                out.write(key);
                out.writeLong(timestamp);
                out.writeUTF(writer);
                out.writeLong(expiry.expiresAtMillis());
                out.writeLong(expiry.maxIdleMillis());
                out.writeInt(length);
                out.write(digest);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return bytes.toByteArray();
        }

        static Header decode(byte[] bytes) throws IOException {
            DataInputStream in = new BoundedInput(bytes);
            int version = in.readByte();
            if (version != HEADER_VERSION) {
                throw new IOException("unknown block header version " + version);
            }
            String map = in.readUTF();
            int keyLength = in.readInt();
            if (keyLength < 0 || keyLength > bytes.length) {
                throw new IOException("bad key length " + keyLength);
            }
            byte[] key = new byte[keyLength];
            in.readFully(key);
            long timestamp = in.readLong();
            String writer = in.readUTF();
            Expiry expiry = new Expiry(in.readLong(), in.readLong());
            int length = in.readInt();
            byte[] digest = new byte[EntryVersion.DIGEST_BYTES];
            in.readFully(digest);
            return new Header(map, key, timestamp, writer, expiry, length, digest);
        }
    }
}
