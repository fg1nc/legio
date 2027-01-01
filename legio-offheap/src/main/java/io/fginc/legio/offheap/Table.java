package io.fginc.legio.offheap;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.KeyHash;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * The entries of one map in one partition, outside the heap: a log of records in chunks, and a hash
 * index on them. Not thread-safe: the store calls it under the lock of the partition.
 *
 * <p><b>Records.</b> A record holds one entry, 8-byte aligned, and is written once: a new version
 * goes to the end of the log, unless it fits in the record of the old one (same size or up to half
 * smaller). Layout, native byte order:
 *
 * <pre>
 *  0 int  capacity     bytes of the record, header included
 *  4 int  key length
 *  8 int  value length, -1 for a removal marker
 * 12 int  writer       number given by {@link Names}
 * 16 long timestamp    hybrid logical clock of the write
 * 24 long expires at   0: no time to live
 * 32 long max idle     0: none
 * 40 long last access  node-local read record
 * 48 long hits         node-local read record
 * 56      key bytes, then value bytes, then padding to 8
 * </pre>
 *
 * <p><b>Chunks.</b> The log grows by chunks of {@link #MIN_CHUNK} doubling up to
 * {@link #MAX_CHUNK}; a record larger than a quarter of that gets a chunk of its own. A chunk whose
 * records are all dead is freed at once. When the log needs a new chunk and half of its bytes are
 * dead, compaction moves the live records of the chunks that are at least half dead to the end of
 * the log and frees those chunks. When the store is at its limit, compaction takes every chunk
 * with dead records before the write is refused.
 *
 * <p><b>Index.</b> Open addressing with linear probing over slots of 16 bytes (reference of the
 * record, hash of the key), between 1/8 and 3/4 full; a removal shifts the following slots back
 * instead of leaving a tombstone. A reference is the chunk number (from 1, so 0 marks an empty
 * slot) in the upper 32 bits and the offset in the chunk in the lower 32.
 */
final class Table {

    static final int HEADER = 56;
    static final long MIN_CHUNK = 4 << 10;
    static final long MAX_CHUNK = 1 << 20;
    static final long LARGE_RECORD = MAX_CHUNK / 4;
    static final int SLOT = 16;
    static final int MIN_SLOTS = 16;

    private static final ValueLayout.OfInt INT = ValueLayout.JAVA_INT;
    private static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG;
    private static final long CAPACITY = 0;
    private static final long KEY_LENGTH = 4;
    private static final long VALUE_LENGTH = 8;
    private static final long WRITER = 12;
    private static final long TIMESTAMP = 16;
    private static final long EXPIRES_AT = 24;
    private static final long MAX_IDLE = 32;
    private static final long LAST_ACCESS = 40;
    private static final long HITS = 48;

    /** One chunk of the log. */
    private static final class Chunk {
        final NativeMemory.Block block;
        final MemorySegment memory;
        final int id;
        /** Bytes written from the start. */
        long top;
        /** Capacity of the live records. */
        long live;

        Chunk(NativeMemory.Block block, int id) {
            this.block = block;
            this.memory = block.segment();
            this.id = id;
        }
    }

    private final String map;
    private final NativeMemory memory;
    private final Names writers;
    private final KeyHash keyHash;

    /** Chunks by number; index 0 unused, null for a freed number. */
    private final List<Chunk> chunks = new ArrayList<>(Arrays.asList(new Chunk[1]));

    private final List<Integer> freeIds = new ArrayList<>();
    private Chunk head;
    /** Bytes of all chunks, and of the live records in them. */
    private long chunkBytes;

    private long liveBytes;
    /** Key and value bytes of the live entries. */
    private long dataBytes;
    /** Live entries with a time to live or a max idle. */
    private int expiring;

    private NativeMemory.Block indexBlock;
    private MemorySegment index;
    private long mask;
    private int size;
    private int live;

    /** @param keyHash hash of the index, seeded: shared by the tables of one store */
    Table(String map, NativeMemory memory, Names writers, KeyHash keyHash) {
        this.map = map;
        this.keyHash = keyHash;
        this.memory = memory;
        this.writers = writers;
        indexBlock = allocate((long) MIN_SLOTS * SLOT, false);
        index = indexBlock.segment();
        mask = MIN_SLOTS - 1;
        memory.use(indexBlock.size());
    }

    /** Entries, removal markers included. */
    int size() {
        return size;
    }

    /** Entries without the removal markers. */
    int live() {
        return live;
    }

    /** Key and value bytes of the live entries. */
    long dataBytes() {
        return dataBytes;
    }

    /** Removal markers. */
    int removed() {
        return size - live;
    }

    /** Live entries with a time to live or a max idle. */
    int expiring() {
        return expiring;
    }

    /** Native bytes the entries take: their records and the index. */
    long usedBytes() {
        return liveBytes + index.byteSize();
    }

    /** Native bytes held: chunks and index. */
    long reservedBytes() {
        return chunkBytes + index.byteSize();
    }

    Versioned get(byte[] key) {
        long slot = find(key, hash(key));
        return slot < 0 ? null : versioned(ref(slot));
    }

    EntryVersion version(byte[] key) {
        long slot = find(key, hash(key));
        return slot < 0 ? null : version(ref(slot));
    }

    EntryAccess access(byte[] key) {
        long slot = find(key, hash(key));
        if (slot < 0) {
            return EntryAccess.NONE;
        }
        MemorySegment chunk = chunk(ref(slot));
        long at = offset(ref(slot));
        return new EntryAccess(chunk.get(LONG, at + LAST_ACCESS), chunk.get(LONG, at + HITS));
    }

    void touch(byte[] key, long millis) {
        long slot = find(key, hash(key));
        if (slot >= 0) {
            MemorySegment chunk = chunk(ref(slot));
            long at = offset(ref(slot));
            chunk.set(LONG, at + LAST_ACCESS, Math.max(chunk.get(LONG, at + LAST_ACCESS), millis));
            chunk.set(LONG, at + HITS, chunk.get(LONG, at + HITS) + 1);
        }
    }

    /** Stores or replaces the entry, keeping its access record; on failure nothing changed. */
    void put(byte[] key, Versioned value, Runnable beforePublish) {
        byte[] bytes = value.value();
        long needed = recordSize(key.length, bytes == null ? 0 : bytes.length);
        if (needed > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("entry too large for the off-heap store: " + needed + " bytes");
        }
        int hash = hash(key);
        long slot = find(key, hash);
        if (slot >= 0) {
            MemorySegment chunk = chunk(ref(slot));
            long at = offset(ref(slot));
            int capacity = chunk.get(INT, at + CAPACITY);
            boolean wasRemoved = chunk.get(INT, at + VALUE_LENGTH) < 0;
            long dataChange = data(key, value) - (wasRemoved ? 0 : key.length + chunk.get(INT, at + VALUE_LENGTH));
            int expiringChange = expiring(value) - expiring(chunk, at);
            if (needed <= capacity && needed * 2 >= capacity) {
                beforePublish.run();
                write(chunk, at, capacity, key, value);
            } else {
                Chunk reserved;
                try {
                    reserved = reserve((int) needed, false);
                } catch (StoreFullException e) {
                    if (needed > capacity) {
                        throw e;
                    }
                    // At the limit, a smaller version takes the old record whatever its size: a
                    // removal marker always finds room. The record shrinks to its new size, so the
                    // rest of it counts as dead and compaction gets it back. The append may have
                    // moved the record.
                    long moved = ref(find(key, hash));
                    Chunk owner = chunks.get(chunkId(moved));
                    int slack = owner.memory.get(INT, offset(moved) + CAPACITY) - (int) needed;
                    // Never negative: a record always keeps at least half of its capacity, and
                    // compaction only shrinks it to its exact size, larger than this version.
                    assert slack >= 0 : "record shrank below the new version: " + slack;
                    beforePublish.run();
                    write(owner.memory, offset(moved), (int) needed, key, value);
                    owner.live -= slack;
                    liveBytes -= slack;
                    memory.use(-slack);
                    live += (wasRemoved ? 0 : -1) + (value.removed() ? 0 : 1);
                    dataBytes += dataChange;
                    expiring += expiringChange;
                    return;
                }
                long ref = journalReserved(reserved, (int) needed, beforePublish);
                // The append may have compacted the log and moved the old record: find it again.
                slot = find(key, hash);
                long old = ref(slot);
                MemorySegment from = chunk(old);
                MemorySegment target = chunk(ref);
                long to = offset(ref);
                write(target, to, (int) needed, key, value);
                target.set(LONG, to + LAST_ACCESS, from.get(LONG, offset(old) + LAST_ACCESS));
                target.set(LONG, to + HITS, from.get(LONG, offset(old) + HITS));
                addLive(ref, needed);
                index.set(LONG, slot * SLOT, ref);
                dead(old);
            }
            live += (wasRemoved ? 0 : -1) + (value.removed() ? 0 : 1);
            dataBytes += dataChange;
            expiring += expiringChange;
            return;
        }
        long slots = mask + 1;
        boolean grow = (size + 1L) * 4 > slots * 3;
        if (grow) {
            resize(slots * 2, false);
        }
        long ref;
        try {
            ref = journalReserved(reserve((int) needed, false), (int) needed, beforePublish);
        } catch (RuntimeException | Error e) {
            if (grow) {
                // Rehash the current references: reserving the record may have compacted the log.
                resize(slots, true);
            }
            throw e;
        }
        write(chunk(ref), offset(ref), (int) needed, key, value);
        long free = ~find(key, hash);
        index.set(LONG, free * SLOT, ref);
        index.set(INT, free * SLOT + 8, hash);
        size++;
        live += value.removed() ? 0 : 1;
        dataBytes += data(key, value);
        expiring += expiring(value);
        addLive(ref, needed);
    }

    private static long data(byte[] key, Versioned value) {
        return value.removed() ? 0 : key.length + value.value().length;
    }

    private static int expiring(Versioned value) {
        return value.removed() || value.expiry().none() ? 0 : 1;
    }

    private static int expiring(MemorySegment chunk, long at) {
        return chunk.get(INT, at + VALUE_LENGTH) >= 0
                        && (chunk.get(LONG, at + EXPIRES_AT) != 0 || chunk.get(LONG, at + MAX_IDLE) != 0)
                ? 1
                : 0;
    }

    /** The partition write lock holds the room until the journal accepts the record. */
    private long journalReserved(Chunk target, int bytes, Runnable beforePublish) {
        try {
            beforePublish.run();
        } catch (RuntimeException | Error e) {
            // A fresh chunk has not replaced the head yet. Keep the head left by any compaction.
            if (target.top == 0) {
                freeChunk(target);
            }
            throw e;
        }
        return append(target, bytes);
    }

    /** Forgets the entry, without leaving a removal marker. */
    void remove(byte[] key) {
        long slot = find(key, hash(key));
        if (slot >= 0) {
            removeSlot(slot);
            shrink();
        }
    }

    /**
     * Removes the entries matching {@code filter}, which may call {@link #get} and {@link #access}.
     * Returns whether anything was removed.
     */
    boolean removeIf(Predicate<StoredEntry> filter) {
        // Test every entry first: a removal shifts slots back and could make an entry be tested
        // twice or not at all.
        long[] refs = new long[16];
        int[] hashes = new int[16];
        int matched = 0;
        for (long slot = 0; slot <= mask; slot++) {
            long ref = ref(slot);
            if (ref != 0 && filter.test(entry(ref))) {
                if (matched == refs.length) {
                    refs = Arrays.copyOf(refs, matched * 2);
                    hashes = Arrays.copyOf(hashes, matched * 2);
                }
                refs[matched] = ref;
                hashes[matched++] = index.get(INT, slot * SLOT + 8);
            }
        }
        for (int i = 0; i < matched; i++) {
            long slot = hashes[i] & mask;
            while (ref(slot) != refs[i]) {
                slot = (slot + 1) & mask;
            }
            removeSlot(slot);
        }
        shrink();
        return matched > 0;
    }

    /**
     * Part of a pass over the entries, copied to the heap: adds those from the slot below {@code cursor}
     * down until their records reach {@code bytes}, at least one. The cursor is that of {@link
     * #forEachVersion(long, int, Consumer)}.
     */
    long entries(long cursor, long bytes, List<StoredEntry> copied) {
        long slot = cursor == 0 ? mask + 1 : Math.min(cursor, mask + 1);
        long left = bytes;
        while (slot > 0 && left > 0) {
            long ref = ref(--slot);
            if (ref != 0) {
                copied.add(entry(ref));
                left -= chunk(ref).get(INT, offset(ref) + CAPACITY);
            }
        }
        return slot;
    }

    /** The version of every entry, without its value. */
    void forEachVersion(Consumer<EntryVersion> action) {
        for (long slot = 0; slot <= mask; slot++) {
            long ref = ref(slot);
            if (ref != 0) {
                action.accept(version(ref));
            }
        }
    }

    /**
     * Part of a pass over the versions: at most {@code limit} entries from the slot below {@code
     * cursor} down, the cursor being the number of slots left ({@code 0} starts at the top). Returns
     * the next cursor, {@code 0} at the end. A removal shifts the slots after the freed one back, so
     * entries not yet visited stay below the cursor, except across the wrap of the index or after
     * the index is resized.
     */
    long forEachVersion(long cursor, int limit, Consumer<EntryVersion> action) {
        long slot = cursor == 0 ? mask + 1 : Math.min(cursor, mask + 1);
        List<EntryVersion> versions = new ArrayList<>(Math.min(limit, live + 16));
        while (slot > 0 && versions.size() < limit) {
            long ref = ref(--slot);
            if (ref != 0) {
                versions.add(version(ref));
            }
        }
        versions.forEach(action);
        return slot;
    }

    private EntryVersion version(long ref) {
        MemorySegment chunk = chunk(ref);
        long at = offset(ref);
        int valueLength = chunk.get(INT, at + VALUE_LENGTH);
        boolean removed = valueLength < 0;
        return new EntryVersion(
                map,
                key(chunk, at),
                chunk.get(LONG, at + TIMESTAMP),
                writers.name(chunk.get(INT, at + WRITER)),
                expiry(chunk, at),
                removed,
                removed ? 0 : valueLength,
                null);
    }

    /**
     * Up to {@code count} distinct live entries: the live ones met from a random slot on. Entries are
     * placed by the hash of their key, so a run of slots is a random set of keys.
     */
    List<StoredEntry> sample(int count, RandomGenerator random) {
        int wanted = Math.min(count, live);
        List<StoredEntry> picked = new ArrayList<>(wanted);
        long start = random.nextLong(mask + 1);
        for (long i = 0; i <= mask && picked.size() < wanted; i++) {
            long ref = ref((start + i) & mask);
            if (ref != 0 && chunk(ref).get(INT, offset(ref) + VALUE_LENGTH) >= 0) {
                picked.add(entry(ref));
            }
        }
        return picked;
    }

    /** Frees every chunk and the index. The table is unusable afterwards. */
    void free() {
        for (Chunk chunk : chunks) {
            if (chunk != null) {
                memory.free(chunk.block);
            }
        }
        chunks.clear();
        memory.use(-usedBytes());
        memory.free(indexBlock);
        index = null;
        head = null;
        size = 0;
        live = 0;
        liveBytes = 0;
        dataBytes = 0;
        expiring = 0;
        chunkBytes = 0;
    }

    /** Moves the live records out of every chunk with dead ones. Returns the bytes freed. */
    long compactAll() {
        return compact(c -> c.live < c.top);
    }

    // ---------------------------------------------------------------- records

    private void write(MemorySegment chunk, long at, int capacity, byte[] key, Versioned value) {
        byte[] bytes = value.value();
        chunk.set(INT, at + CAPACITY, capacity);
        chunk.set(INT, at + KEY_LENGTH, key.length);
        chunk.set(INT, at + VALUE_LENGTH, bytes == null ? -1 : bytes.length);
        chunk.set(INT, at + WRITER, writers.id(value.writer()));
        chunk.set(LONG, at + TIMESTAMP, value.timestamp());
        chunk.set(LONG, at + EXPIRES_AT, value.expiry().expiresAtMillis());
        chunk.set(LONG, at + MAX_IDLE, value.expiry().maxIdleMillis());
        MemorySegment.copy(key, 0, chunk, ValueLayout.JAVA_BYTE, at + HEADER, key.length);
        if (bytes != null) {
            MemorySegment.copy(bytes, 0, chunk, ValueLayout.JAVA_BYTE, at + HEADER + key.length, bytes.length);
        }
    }

    private StoredEntry entry(long ref) {
        MemorySegment chunk = chunk(ref);
        long at = offset(ref);
        return new StoredEntry(map, key(chunk, at), versioned(chunk, at));
    }

    private Versioned versioned(long ref) {
        return versioned(chunk(ref), offset(ref));
    }

    private Versioned versioned(MemorySegment chunk, long at) {
        int keyLength = chunk.get(INT, at + KEY_LENGTH);
        int valueLength = chunk.get(INT, at + VALUE_LENGTH);
        byte[] value = null;
        if (valueLength >= 0) {
            value = new byte[valueLength];
            MemorySegment.copy(chunk, ValueLayout.JAVA_BYTE, at + HEADER + keyLength, value, 0, valueLength);
        }
        return new Versioned(
                value,
                chunk.get(LONG, at + TIMESTAMP),
                writers.name(chunk.get(INT, at + WRITER)),
                value == null ? Expiry.NONE : expiry(chunk, at));
    }

    private static Expiry expiry(MemorySegment chunk, long at) {
        long expiresAt = chunk.get(LONG, at + EXPIRES_AT);
        long maxIdle = chunk.get(LONG, at + MAX_IDLE);
        return expiresAt == 0 && maxIdle == 0 ? Expiry.NONE : new Expiry(expiresAt, maxIdle);
    }

    private static byte[] key(MemorySegment chunk, long at) {
        byte[] key = new byte[chunk.get(INT, at + KEY_LENGTH)];
        MemorySegment.copy(chunk, ValueLayout.JAVA_BYTE, at + HEADER, key, 0, key.length);
        return key;
    }

    static long recordSize(int keyLength, int valueLength) {
        return (HEADER + (long) keyLength + valueLength + 7) & ~7L;
    }

    // ---------------------------------------------------------------- log

    /** Finds room without advancing the head or replacing it with an uncommitted chunk. */
    private Chunk reserve(int bytes, boolean compacting) {
        if (bytes > LARGE_RECORD) {
            return chunkOrCompact(bytes, bytes, compacting);
        }
        if (!fits(bytes)) {
            if (!compacting && (chunkBytes - liveBytes) * 2 >= chunkBytes) {
                compact(c -> c.live * 2 <= c.top);
            }
            if (!fits(bytes)) {
                // A quarter of the table, between MIN_CHUNK and MAX_CHUNK: an unfilled chunk wastes
                // little of a small table.
                long size = Math.clamp(Long.highestOneBit(Math.max(liveBytes / 4, 1)), MIN_CHUNK, MAX_CHUNK);
                Chunk chunk = chunkOrCompact(Math.max(size, bytes), bytes, compacting);
                if (chunk != null) {
                    return chunk;
                }
            }
        }
        return head;
    }

    private long append(Chunk target, int bytes) {
        if (bytes <= LARGE_RECORD) {
            head = target;
        }
        long ref = reference(target.id, target.top);
        target.top += bytes;
        return ref;
    }

    private boolean fits(int bytes) {
        return head != null && head.top + bytes <= head.memory.byteSize();
    }

    /**
     * A new chunk of {@code size} bytes, else one of {@code least}. At the limit, compacts the
     * whole log first and returns {@code null} when the head then has room for {@code least}.
     */
    private Chunk chunkOrCompact(long size, long least, boolean compacting) {
        Chunk chunk = newChunk(size, compacting);
        if (chunk == null && !compacting) {
            if (compactAll() > 0 && least <= LARGE_RECORD && fits((int) least)) {
                return null;
            }
            chunk = newChunk(size, false);
            if (chunk == null && least < size) {
                chunk = newChunk(Math.max(least, MIN_CHUNK), false);
            }
        }
        if (chunk == null) {
            throw full(least);
        }
        return chunk;
    }

    /** A new chunk, or {@code null} at the limit (never with {@code overdraft}, short of system memory). */
    private Chunk newChunk(long bytes, boolean overdraft) {
        NativeMemory.Block block = memory.allocate(bytes, overdraft);
        if (block == null) {
            return null;
        }
        int id;
        if (freeIds.isEmpty()) {
            id = chunks.size();
            chunks.add(null);
        } else {
            id = freeIds.removeLast();
        }
        Chunk chunk = new Chunk(block, id);
        chunks.set(id, chunk);
        chunkBytes += bytes;
        return chunk;
    }

    private NativeMemory.Block allocate(long bytes, boolean overdraft) {
        NativeMemory.Block block = memory.allocate(bytes, overdraft);
        if (block == null) {
            throw full(bytes);
        }
        return block;
    }

    private StoreFullException full(long bytes) {
        return new StoreFullException("Off-heap store full: " + bytes + " more bytes for map " + map
                + " would exceed the limit of " + memory.maxBytes() + " bytes (" + memory.reservedBytes()
                + " reserved, " + memory.usedBytes() + " used)");
    }

    private void addLive(long ref, long bytes) {
        chunks.get(chunkId(ref)).live += bytes;
        liveBytes += bytes;
        memory.use(bytes);
    }

    /** The record at {@code ref} is no longer referenced. */
    private void dead(long ref) {
        Chunk chunk = chunks.get(chunkId(ref));
        int capacity = chunk.memory.get(INT, offset(ref) + CAPACITY);
        chunk.live -= capacity;
        liveBytes -= capacity;
        memory.use(-capacity);
        if (chunk.live == 0 && chunk != head) {
            freeChunk(chunk);
        }
    }

    private void freeChunk(Chunk chunk) {
        chunks.set(chunk.id, null);
        freeIds.add(chunk.id);
        chunkBytes -= chunk.memory.byteSize();
        memory.free(chunk.block);
    }

    /**
     * Moves the live records of the chunks {@code victim} picks (never the head) to the end of the
     * log, then frees those chunks. Returns the bytes freed.
     */
    private long compact(Predicate<Chunk> victim) {
        boolean[] moving = new boolean[chunks.size()];
        boolean any = false;
        for (Chunk chunk : chunks) {
            if (chunk != null && chunk != head && victim.test(chunk)) {
                moving[chunk.id] = true;
                any = true;
            }
        }
        if (!any) {
            return 0;
        }
        long before = chunkBytes;
        for (long slot = 0; slot <= mask; slot++) {
            long ref = ref(slot);
            if (ref != 0 && chunkId(ref) < moving.length && moving[chunkId(ref)]) {
                MemorySegment from = chunk(ref);
                long at = offset(ref);
                int capacity = from.get(INT, at + CAPACITY);
                int needed =
                        (int) recordSize(from.get(INT, at + KEY_LENGTH), Math.max(0, from.get(INT, at + VALUE_LENGTH)));
                long to = append(reserve(needed, true), needed);
                MemorySegment target = chunk(to);
                MemorySegment.copy(from, at, target, offset(to), needed);
                target.set(INT, offset(to) + CAPACITY, needed);
                index.set(LONG, slot * SLOT, to);
                chunks.get(chunkId(ref)).live -= capacity;
                liveBytes += needed - capacity;
                memory.use(needed - capacity);
                chunks.get(chunkId(to)).live += needed;
            }
        }
        for (int id = 1; id < moving.length; id++) {
            if (moving[id]) {
                freeChunk(chunks.get(id));
            }
        }
        return before - chunkBytes;
    }

    private MemorySegment chunk(long ref) {
        return chunks.get(chunkId(ref)).memory;
    }

    private static long reference(int chunk, long offset) {
        return (long) chunk << 32 | offset;
    }

    private static int chunkId(long ref) {
        return (int) (ref >>> 32);
    }

    private static long offset(long ref) {
        return ref & 0xFFFF_FFFFL;
    }

    // ---------------------------------------------------------------- index

    /** Seeded hash of a key; keys chosen to collide cannot be computed (see {@link KeyHash}). */
    int hash(byte[] key) {
        return keyHash.hash(key);
    }

    private long ref(long slot) {
        return index.get(LONG, slot * SLOT);
    }

    /** The slot of {@code key}, or {@code ~slot} of the empty slot where it would go. */
    private long find(byte[] key, int hash) {
        long slot = hash & mask;
        while (true) {
            long ref = ref(slot);
            if (ref == 0) {
                return ~slot;
            }
            if (index.get(INT, slot * SLOT + 8) == hash && sameKey(ref, key)) {
                return slot;
            }
            slot = (slot + 1) & mask;
        }
    }

    private boolean sameKey(long ref, byte[] key) {
        MemorySegment chunk = chunk(ref);
        long at = offset(ref);
        if (chunk.get(INT, at + KEY_LENGTH) != key.length) {
            return false;
        }
        return MemorySegment.mismatch(
                        chunk, at + HEADER, at + HEADER + key.length, MemorySegment.ofArray(key), 0, key.length)
                < 0;
    }

    private void removeSlot(long slot) {
        long ref = ref(slot);
        int valueLength = chunk(ref).get(INT, offset(ref) + VALUE_LENGTH);
        if (valueLength >= 0) {
            live--;
            dataBytes -= chunk(ref).get(INT, offset(ref) + KEY_LENGTH) + valueLength;
            expiring -= expiring(chunk(ref), offset(ref));
        }
        size--;
        dead(ref);
        // Backward shift: move later slots of the same run into the hole when their home allows.
        long hole = slot;
        long next = slot;
        while (true) {
            next = (next + 1) & mask;
            long moved = ref(next);
            if (moved == 0) {
                break;
            }
            long home = index.get(INT, next * SLOT + 8) & mask;
            boolean stays = hole <= next ? hole < home && home <= next : hole < home || home <= next;
            if (!stays) {
                index.set(LONG, hole * SLOT, moved);
                index.set(INT, hole * SLOT + 8, index.get(INT, next * SLOT + 8));
                hole = next;
            }
        }
        index.set(LONG, hole * SLOT, 0L);
        index.set(INT, hole * SLOT + 8, 0);
    }

    /** Halves the index while it is less than 1/8 full. */
    private void shrink() {
        long slots = mask + 1;
        while (slots > MIN_SLOTS && (long) size * 8 < slots) {
            slots /= 2;
        }
        if (slots != mask + 1) {
            // Shrinking gives memory back: allowed over the limit, so that a removal never fails.
            resize(slots, true);
        }
    }

    private void resize(long slots, boolean overdraft) {
        NativeMemory.Block block = allocate(slots * SLOT, overdraft);
        MemorySegment grown = block.segment();
        long newMask = slots - 1;
        for (long slot = 0; slot <= mask; slot++) {
            long ref = ref(slot);
            if (ref != 0) {
                int hash = index.get(INT, slot * SLOT + 8);
                long to = hash & newMask;
                while (grown.get(LONG, to * SLOT) != 0) {
                    to = (to + 1) & newMask;
                }
                grown.set(LONG, to * SLOT, ref);
                grown.set(INT, to * SLOT + 8, hash);
            }
        }
        memory.use(block.size() - indexBlock.size());
        memory.free(indexBlock);
        indexBlock = block;
        index = grown;
        mask = newMask;
    }
}
