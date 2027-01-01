package io.fginc.legio.internal.data;

import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.data.DataMessages.FlushRequest;
import io.fginc.legio.internal.data.DataMessages.FlushResponse;
import io.fginc.legio.internal.data.DataMessages.Requeue;
import io.fginc.legio.internal.data.DataMessages.Unflushed;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.Versioned;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The write-behind queues of the maps backed by a {@link io.fginc.legio.spi.MapStore}.
 *
 * <p>The queue of a map is itself a map, {@code __legio.mapstore/<map>}, keyed by the same key
 * bytes: each entry is the pending write of its key (the value to store, or a deletion) with the
 * time of its first queued write. Its entries are therefore in the key's partition, written under
 * the same lock as the value, copied to the backups with it, moved by migrations and hand-offs,
 * repaired by the comparison of copies: a pending write has exactly the durability of the write.
 * A later write of the key replaces the pending value and keeps the first time (coalescing).
 *
 * <p>Each data member stores the queued keys of the partitions it serves as primary, oldest first,
 * in batches; a key leaves the queue (a removal marker replicated to the backups) only when the
 * value that was stored is still the pending one. One flush runs at a time per member, so the calls
 * for one key are in order. A failed batch stays queued and the map backs off.
 *
 * <p><b>Due order.</b> For each partition it serves, a member keeps in memory the live queue
 * entries ordered by first queued time ({@link Pending#firstMillis}), built once by reading the
 * partition's queues when it claims the partition, and kept up to date by the writes it queues and
 * removes. A copy changed from outside (entries merged from another copy) is read again. A flush
 * therefore costs the due entries, not the size of the queues nor their removal markers.
 *
 * <p><b>Former primary.</b> A batch in the store when the member loses the partition may land after
 * the new primary stored newer values. The member then asks the partition's primary of the moment
 * to queue the current value of each key of that batch again ({@link Requeue}): the store ends with
 * the map's value, a value that must stay out of the store excepted ({@link StoreMarks}).
 *
 * <p><b>On request.</b> {@link #handleFlush} stores the queue of one map at once, for {@code flush()}.
 *
 * <p>A member that does not see the minimum cluster size protecting a map's writes ({@link
 * MapConfig#minClusterSize()}) leaves that map's queue untouched, graceful shutdown included: on the
 * smaller side of a split, the larger side may already have stored newer values of the same keys.
 * The queue entries stay, copied as usual, and are stored once the members are seen again.
 */
final class WriteBehind {

    private static final System.Logger LOG = System.getLogger(WriteBehind.class.getName());

    /** Prefix of the queue maps; the user map's name follows. */
    static final String PREFIX = "__legio.mapstore/";

    /** How often each member looks for due writes. */
    static final Duration TICK = Duration.ofMillis(100);

    private static final byte DELETE = 0;
    private static final byte STORE = 1;

    /** A queued write: the value to store, {@code null} to delete, and when it was first queued. */
    record Pending(byte[] value, long firstMillis) {

        static Pending decode(byte[] bytes) {
            ByteBuffer in = ByteBuffer.wrap(bytes);
            byte kind = in.get();
            long first = in.getLong();
            if (kind == DELETE) {
                return new Pending(null, first);
            }
            byte[] value = new byte[in.remaining()];
            in.get(value);
            return new Pending(value, first);
        }

        byte[] encode() {
            int length = value == null ? 0 : value.length;
            ByteBuffer out = ByteBuffer.allocate(1 + Long.BYTES + length);
            out.put(value == null ? DELETE : STORE).putLong(firstMillis);
            if (value != null) {
                out.put(value);
            }
            return out.array();
        }
    }

    /** A due write found on a partition: its queue entry as read, to remove it only if unchanged. */
    private record Due(int partition, byte[] key, Versioned queued, Pending pending) {}

    /**
     * Retry state of a map whose last batch failed: when the next attempt may run, the wait before it,
     * and when the last warning about it was logged.
     */
    private record Backoff(long nextMillis, long delayMillis, long warnedMillis) {}

    /** While a map's store keeps failing, a warning is logged at most this often. */
    static final long WARNING_PERIOD_MILLIS = Duration.ofMinutes(1).toMillis();

    /** A live queue entry in the due order of its map's queue in a partition. */
    private record Slot(long firstMillis, ByteBuffer key) {}

    private static final Comparator<Slot> DUE_ORDER =
            Comparator.comparingLong(Slot::firstMillis).thenComparing(Slot::key);

    /** The live entries of one map's queue in a partition, in due order. */
    private static final class Order {
        final TreeSet<Slot> slots = new TreeSet<>(DUE_ORDER);
        final Map<ByteBuffer, Slot> byKey = new HashMap<>();
    }

    /**
     * The live queue entries of a partition this member serves, by map, in due order; guarded by
     * the partition lock. Valid for the epoch it was built in.
     */
    private static final class Queued {
        long epoch = -1;
        final Map<String, Order> maps = new HashMap<>();

        void invalidate() {
            epoch = -1;
            maps.clear();
        }

        void put(String map, ByteBuffer key, long firstMillis) {
            Order order = maps.computeIfAbsent(map, m -> new Order());
            Slot slot = new Slot(firstMillis, key);
            Slot previous = order.byKey.put(key, slot);
            if (previous != null) order.slots.remove(previous);
            order.slots.add(slot);
        }

        void remove(String map, ByteBuffer key) {
            Order order = maps.get(map);
            Slot previous = order == null ? null : order.byKey.remove(key);
            if (previous != null) order.slots.remove(previous);
        }
    }

    private final PartitionService partitions;
    private final PartitionStore store;
    private final Replication replication;
    private final HybridClock hybridClock;
    private final Clock clock;
    private final Scheduler scheduler;
    private final Messenger messenger;
    private final Supplier<String> self;
    private final Function<String, MapConfig> settings;
    private final Function<String, Maps.Store> stores;
    private final Predicate<String> paused;
    private final Duration patience;
    private final Map<String, Backoff> backoff = new ConcurrentHashMap<>();
    private final AtomicBoolean flushing = new AtomicBoolean();
    /** Writes given to the external stores by this member. */
    private final LongAdder stored = new LongAdder();

    private final Queued[] queued;
    /** Keys stored by a batch that landed after their partition moved: to queue again at its primary. */
    private final List<Requeue> requeues = new ArrayList<>();

    /** @param patience how long a graceful shutdown waits for a periodic flush to end */
    WriteBehind(
            PartitionService partitions,
            PartitionStore store,
            Replication replication,
            HybridClock hybridClock,
            Clock clock,
            Scheduler scheduler,
            Messenger messenger,
            Supplier<String> self,
            Function<String, MapConfig> settings,
            Function<String, Maps.Store> stores,
            Predicate<String> paused,
            Duration patience) {
        this.partitions = partitions;
        this.store = store;
        this.replication = replication;
        this.hybridClock = hybridClock;
        this.clock = clock;
        this.scheduler = scheduler;
        this.messenger = messenger;
        this.self = self;
        this.settings = settings;
        this.stores = stores;
        this.paused = paused;
        this.patience = patience;
        this.queued = new Queued[partitions.partitionCount()];
        for (int p = 0; p < queued.length; p++) {
            queued[p] = new Queued();
        }
    }

    static String queueOf(String map) {
        return PREFIX + map;
    }

    /** The pending write of the key, {@code null} when none. Caller holds the lock. */
    Pending pending(int p, String map, byte[] key) {
        Versioned queued = store.get(p, queueOf(map), key);
        return queued == null || queued.removed() ? null : Pending.decode(queued.value());
    }

    /**
     * Queues {@code written} (a value or a removal) for the store, keeping the first queued time of
     * a write still pending; returns the queue entry to replicate. Caller holds the lock.
     */
    Versioned enqueue(int p, String map, byte[] key, Versioned written, long nowMillis) {
        Pending previous = pending(p, map, key);
        Pending next = new Pending(written.value(), previous == null ? nowMillis : previous.firstMillis());
        Versioned entry = new Versioned(next.encode(), written.timestamp(), written.writer());
        store.put(p, queueOf(map), key, entry);
        Queued index = current(p);
        if (index != null) index.put(map, ByteBuffer.wrap(key), next.firstMillis());
        return entry;
    }

    /**
     * Queues {@code written}, then has {@code keep} store it in the map: both, or neither. In this order, whatever
     * the map keeps is on its way to the external store, even if the member stops in between. Caller holds the lock.
     *
     * @param keep   stores the write in the map; {@code null} when done, else why it could not
     * @param queued receives the queue entry to replicate, once the map keeps the write
     * @return {@code null} when both are done, else why, with the map and the queue as they were
     * @throws UncheckedIOException when a disk refuses either; same state
     * @throws UnknownOutcomeException when the map could not keep the write, nor the queue drop it: the external
     *     store will get it
     */
    String keep(
            int p,
            String map,
            byte[] key,
            Versioned written,
            long nowMillis,
            Supplier<String> keep,
            Consumer<Versioned> queued) {
        Versioned before = store.get(p, queueOf(map), key);
        Versioned entry;
        try {
            entry = enqueue(p, map, key, written, nowMillis);
        } catch (StoreFullException e) {
            return "no room to queue it for the MapStore: " + e.getMessage();
        }
        String refusal;
        try {
            refusal = keep.get();
        } catch (RuntimeException e) {
            takeBack(p, map, key, before, e);
            throw e;
        }
        if (refusal == null) queued.accept(entry);
        else takeBack(p, map, key, before, new LegioException(refusal));
        return refusal;
    }

    /** Puts the queue entry of the key back to {@code before}, {@code cause} having kept the write out of the map. */
    private void takeBack(int p, String map, byte[] key, Versioned before, RuntimeException cause) {
        try {
            if (before == null) store.remove(p, queueOf(map), key);
            else store.put(p, queueOf(map), key, before);
        } catch (UncheckedIOException | StoreFullException e) {
            cause.addSuppressed(e);
            LOG.log(
                    System.Logger.Level.WARNING,
                    "A write that map " + map + " could not keep stays queued for its MapStore, which will get it: "
                            + e.getMessage());
            throw new UnknownOutcomeException(
                    "Unknown outcome of a write to " + map + ": the map could not keep it (" + cause.getMessage()
                            + "), and it could not be taken off the queue of the MapStore, which will get it",
                    cause);
        }
        Queued index = current(p);
        if (index != null && (before == null || before.removed())) index.remove(map, ByteBuffer.wrap(key));
    }

    /**
     * The copy of the partition changed from outside: its due order is read again at the next
     * flush. Caller holds the lock.
     */
    void rewritten(int p) {
        queued[p].invalidate();
    }

    /** The due order of the partition when it is up to date for the epoch this member serves; caller holds the lock. */
    private Queued current(int p) {
        Queued index = queued[p];
        return index.epoch >= 0 && index.epoch == partitions.epoch(p) && partitions.serves(p) ? index : null;
    }

    /**
     * Stores what is due: queued at least the map's write delay ago, unless {@code everything}
     * (a graceful shutdown), which also ignores the back-off. A periodic flush returns at once when
     * another one runs; {@code everything} waits for it to end (at most {@code patience}), then makes
     * its own full pass. A partition whose copy is still syncing (another member just left) is
     * stored as soon as it serves: when this member is the last one, nobody else holds its queue.
     * Both waits share {@code patience}.
     */
    void flush(boolean everything) {
        long deadline = clock.nanos() + patience.toNanos();
        if (!acquire(everything, deadline)) {
            return;
        }
        try {
            sendRequeues();
            BitSet all = new BitSet();
            all.set(0, partitions.partitionCount());
            BitSet syncing = pass(all, everything);
            if (everything) {
                storeOnceSynced(syncing, deadline);
            }
        } finally {
            flushing.set(false);
        }
    }

    /** One pass over {@code among}; returns the partitions {@link #collect} left because they sync. */
    private BitSet pass(BitSet among, boolean everything) {
        BitSet syncing = new BitSet();
        collect(among, everything, clock.millis(), syncing).forEach((map, due) -> write(map, due, everything));
        return syncing;
    }

    /** Graceful shutdown: stores the queues of the {@code syncing} partitions as each one serves, until the deadline. */
    private void storeOnceSynced(BitSet syncing, long deadline) {
        BitSet left = syncing;
        while (!left.isEmpty()) {
            if (clock.nanos() - deadline > 0 || !pause()) {
                int writes = left.stream().map(this::queuedWrites).sum();
                LOG.log(
                        System.Logger.Level.WARNING,
                        writes + " queued write(s) of " + left.cardinality() + " partition(s) still syncing were not"
                                + " stored before the shutdown: lost if no other data member remains");
                return;
            }
            left = pass(left, true);
        }
    }

    /** The live entries, in this copy of the partition, of the queues that may be flushed now. */
    private int queuedWrites(int p) {
        int[] writes = {0};
        partitions.withLock(p, () -> {
            for (String queue : store.maps(p)) {
                if (queue.startsWith(PREFIX) && delayOf(queue.substring(PREFIX.length())) >= 0) {
                    store.forEach(p, queue, e -> {
                        if (!e.value().removed()) writes[0]++;
                    });
                }
            }
        });
        return writes[0];
    }

    private boolean acquire(boolean everything, long deadline) {
        if (flushing.compareAndSet(false, true)) {
            return true;
        }
        if (!everything) {
            return false;
        }
        while (!flushing.compareAndSet(false, true)) {
            if (clock.nanos() - deadline > 0) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        "A write-behind flush still runs after " + patience + ": the queues are left to the"
                                + " partitions' next owners");
                return false;
            }
            if (!pause()) {
                return false;
            }
        }
        return true;
    }

    /** Waits a little; false when interrupted. */
    private boolean pause() {
        try {
            scheduler.sleep(Duration.ofMillis(10));
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * The due writes of every queue of the partitions of {@code among} this member serves, by map,
     * oldest first. With {@code everything}, adds to {@code syncing} the partitions this member is
     * the primary of but does not serve yet, when they have queued writes.
     */
    private Map<String, List<Due>> collect(BitSet among, boolean everything, long now, BitSet syncing) {
        Map<String, List<Due>> due = new LinkedHashMap<>();
        Map<String, Long> delays = new HashMap<>();
        for (int p = among.nextSetBit(0); p >= 0; p = among.nextSetBit(p + 1)) {
            if (!everything && !partitions.serves(p)) {
                continue;
            }
            int partition = p;
            partitions.withLock(p, () -> {
                if (!partitions.serves(partition)) {
                    if (everything && partitions.isPrimary(partition) && queuedWrites(partition) > 0) {
                        syncing.set(partition);
                    }
                    return;
                }
                Queued index = current(partition);
                if (index == null) {
                    index = rebuild(partition);
                }
                for (Map.Entry<String, Order> queue : index.maps.entrySet()) {
                    String map = queue.getKey();
                    long delay = delays.computeIfAbsent(map, this::delayOf);
                    if (delay < 0) {
                        continue; // not a write-behind map here, or paused
                    }
                    Backoff waiting = backoff.get(map);
                    if (!everything && waiting != null && now < waiting.nextMillis()) {
                        continue;
                    }
                    List<Slot> gone = new ArrayList<>(0);
                    for (Slot slot : queue.getValue().slots) {
                        if (!everything && now - slot.firstMillis() < delay) {
                            break; // the rest was queued later still
                        }
                        byte[] key = slot.key().array();
                        Versioned entry = store.get(partition, queueOf(map), key);
                        if (entry == null || entry.removed()) {
                            gone.add(slot);
                            continue;
                        }
                        due.computeIfAbsent(map, m -> new ArrayList<>())
                                .add(new Due(partition, key, entry, Pending.decode(entry.value())));
                    }
                    for (Slot slot : gone) {
                        index.remove(map, slot.key());
                    }
                }
            });
        }
        due.values()
                .forEach(list ->
                        list.sort(Comparator.comparingLong(d -> d.pending().firstMillis())));
        return due;
    }

    /** The write delay of a map whose queue may be flushed now, in milliseconds; -1 when it may not. */
    private long delayOf(String map) {
        MapStoreConfig config = settings.apply(map).store();
        if (config == null || !config.writeBehind() || paused.test(map)) {
            return -1;
        }
        return config.writeDelay().toMillis();
    }

    /** Reads the partition's queues into its due order, for the epoch this member serves; caller holds the lock. */
    private Queued rebuild(int p) {
        Queued index = queued[p];
        index.invalidate();
        for (String queue : store.maps(p)) {
            if (!queue.startsWith(PREFIX)) {
                continue;
            }
            String map = queue.substring(PREFIX.length());
            store.forEach(p, queue, e -> {
                if (!e.value().removed()) {
                    index.put(
                            map,
                            ByteBuffer.wrap(e.key()),
                            Pending.decode(e.value().value()).firstMillis());
                }
            });
        }
        index.epoch = partitions.epoch(p);
        return index;
    }

    /** Writes the due entries of one map in batches; stops at the first failure and backs off. */
    private void write(String map, List<Due> due, boolean everything) {
        Maps.Store target = stores.apply(map);
        MapStoreConfig config = settings.apply(map).store();
        if (target == null || config == null) {
            return;
        }
        int size = config.writeBatchSize();
        for (int from = 0; from < due.size(); from += size) {
            try {
                writeBatch(map, target, due.subList(from, Math.min(due.size(), from + size)));
            } catch (Exception | LinkageError e) {
                failed(map, config, e, everything);
                return;
            }
        }
    }

    /** Writes one batch and takes it off the queue; the map's store works: its back-off ends. */
    private void writeBatch(String map, Maps.Store target, List<Due> batch) throws Exception {
        List<Due> stores = new ArrayList<>();
        List<Due> deletes = new ArrayList<>();
        for (Due d : batch) {
            (d.pending().value() == null ? deletes : stores).add(d);
        }
        if (!stores.isEmpty()) {
            target.storeAll(stores.stream()
                    .map(d -> new Maps.KeyValue(d.key(), d.pending().value()))
                    .toList());
            stored.add(stores.size());
            dequeue(map, stores);
        }
        if (!deletes.isEmpty()) {
            target.deleteAll(deletes.stream().map(Due::key).toList());
            stored.add(deletes.size());
            dequeue(map, deletes);
        }
        backoff.remove(map);
    }

    /** Queued writes a requested flush reads at a time, at least; it holds their values meanwhile. */
    static final int FLUSH_CHUNK = 1_000;

    /** What a requested flush read of one partition's queue, to be written. */
    private record Read(Unflushed asked, long epoch, boolean whole) {}

    /**
     * Stores the queue of one map in the partitions asked, write delay and back-off aside, for at most {@code
     * budget}. A partition is done once every write its queue held up to the date asked was stored and this member
     * still serves it: a later value of a key may be queued by then. One that this member does not serve,
     * or had no time for, is left to ask again. A failure ends the call, and leaves the back-off as it is.
     *
     * @param stale whether this member's view may be outdated: it then confirms nothing
     */
    FlushResponse handleFlush(FlushRequest request, BooleanSupplier stale, Duration budget) {
        String map = request.map();
        MapStoreConfig config = settings.apply(map).store();
        Maps.Store target = stores.apply(map);
        if (config == null || !config.writeBehind() || target == null) {
            return unqueued(request);
        }
        if (paused.test(map) || stale.getAsBoolean()) {
            return waiting(request.partitions(), "a primary does not see the members it needs to write to the store");
        }
        long deadline = clock.nanos() + budget.toNanos();
        while (!flushing.compareAndSet(false, true)) {
            if (clock.nanos() - deadline > 0 || !pause()) {
                return new FlushResponse(
                        request.partitions(), stored.sum(), false, "a primary is still writing to the store");
            }
        }
        try {
            sendRequeues();
            return flush(map, config.writeBatchSize(), target, request.partitions(), stale, deadline);
        } finally {
            flushing.set(false);
        }
    }

    private FlushResponse flush(
            String map, int size, Maps.Store target, List<Unflushed> asked, BooleanSupplier stale, long deadline) {
        List<Unflushed> left = new ArrayList<>();
        java.util.ArrayDeque<Unflushed> todo = new java.util.ArrayDeque<>(asked);
        while (!todo.isEmpty()) {
            List<Due> due = new ArrayList<>();
            List<Read> read = new ArrayList<>();
            while (!todo.isEmpty() && due.size() < Math.max(FLUSH_CHUNK, size)) {
                Unflushed next = todo.removeFirst();
                Read part = readQueue(map, next, Math.max(FLUSH_CHUNK, size) - due.size(), due);
                if (part == null) {
                    left.add(next);
                } else {
                    read.add(part);
                }
            }
            due.sort(Comparator.comparingLong(d -> d.pending().firstMillis()));
            for (int from = 0; from < due.size(); from += size) {
                if (from > 0 && clock.nanos() - deadline > 0) {
                    read.forEach(r -> left.add(r.asked()));
                    left.addAll(todo);
                    return new FlushResponse(left, stored.sum(), false, "");
                }
                try {
                    writeBatch(map, target, due.subList(from, Math.min(due.size(), from + size)));
                } catch (Exception | LinkageError e) {
                    read.forEach(r -> left.add(r.asked()));
                    left.addAll(todo);
                    return new FlushResponse(
                            left,
                            stored.sum(),
                            true,
                            "MapStore of " + map + " failed: " + e + "; " + pending(map)
                                    + " write(s) still queued there");
                }
            }
            boolean outdated = stale.getAsBoolean();
            for (Read r : read) {
                int p = r.asked().partition();
                boolean confirmed = !outdated
                        && partitions.withLock(p, () -> partitions.serves(p) && partitions.epoch(p) == r.epoch());
                if (!confirmed) {
                    left.add(r.asked());
                } else if (!r.whole()) {
                    todo.addFirst(r.asked());
                }
            }
            if (!todo.isEmpty() && clock.nanos() - deadline > 0) {
                left.addAll(todo);
                return new FlushResponse(left, stored.sum(), false, "");
            }
        }
        return waiting(left, "a partition is moving to another primary");
    }

    /**
     * Adds to {@code due} the oldest writes queued for {@code map} in a partition, at most {@code limit}, up to the
     * date asked; {@code null} when this member does not serve the partition with its whole queue.
     */
    private Read readQueue(String map, Unflushed asked, int limit, List<Due> due) {
        int p = asked.partition();
        if (p < 0 || p >= partitions.partitionCount()) return null;
        return partitions.withLock(p, () -> {
            if (!partitions.serves(p, map) || partitions.lacks(p, queueOf(map))) return null;
            Queued index = current(p);
            if (index == null) index = rebuild(p);
            Order order = index.maps.get(map);
            long epoch = partitions.epoch(p);
            if (order == null || order.slots.isEmpty()) return new Read(asked, epoch, true);
            long until = asked.until() == Unflushed.ALL ? order.slots.last().firstMillis() : asked.until();
            Unflushed dated = new Unflushed(p, until);
            int taken = 0;
            for (Slot slot : order.slots) {
                if (slot.firstMillis() > until) break;
                if (taken == limit) return new Read(dated, epoch, false);
                byte[] key = slot.key().array();
                Versioned entry = store.get(p, queueOf(map), key);
                if (entry == null || entry.removed()) continue; // the periodic flush drops the slot
                due.add(new Due(p, key, entry, Pending.decode(entry.value())));
                taken++;
            }
            return new Read(dated, epoch, true);
        });
    }

    /** What is left does not wait for the store: writes given to it meanwhile are no progress. */
    private static FlushResponse waiting(List<Unflushed> left, String reason) {
        return new FlushResponse(left, 0, false, left.isEmpty() ? "" : reason);
    }

    /** A map that does not write behind on this member: done, unless a copy brought it queued writes. */
    private FlushResponse unqueued(FlushRequest request) {
        List<Unflushed> left = new ArrayList<>();
        String queue = queueOf(request.map());
        for (Unflushed asked : request.partitions()) {
            int p = asked.partition();
            Boolean empty = partitions.withLock(
                    p, () -> partitions.serves(p, request.map()) ? store.liveCount(p, queue) == 0 : null);
            if (empty == null) {
                left.add(asked);
            } else if (!empty) {
                return new FlushResponse(
                        request.partitions(),
                        stored.sum(),
                        true,
                        "writes are queued for map " + request.map() + ", which has no write-behind store there");
            }
        }
        return waiting(left, "a partition is moving to another primary");
    }

    private void failed(String map, MapStoreConfig config, Throwable error, boolean everything) {
        long first = config.writeDelay().toMillis();
        long now = clock.millis();
        Backoff previous = backoff.get(map);
        long delay = previous == null
                ? first
                : Math.min(MapStoreConfig.MAX_RETRY_DELAY.toMillis(), Math.max(first, previous.delayMillis() * 2));
        // A store that stays down is reported again every period, with what waits for it.
        boolean warn = everything || previous == null || now - previous.warnedMillis() >= WARNING_PERIOD_MILLIS;
        backoff.put(map, new Backoff(now + delay, delay, warn ? now : previous.warnedMillis()));
        if (!warn) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Write-behind store failed again, next attempt in " + delay + " ms: "
                            + (error == null ? "unknown" : error.getClass().getSimpleName()));
            return;
        }
        long waiting = pending(map);
        LOG.log(
                System.Logger.Level.WARNING,
                () -> "Write-behind store of map '" + map + "' failed" + (previous == null ? "" : " again") + ", "
                        + waiting
                        + " write(s) kept queued on this member"
                        + (everything ? "" : ", next attempt in " + delay + " ms") + ": " + error,
                error);
    }

    /**
     * The writes of {@code map} queued for its store in the partitions this member serves, as their
     * due order last read them.
     */
    long pending(String map) {
        long total = 0;
        for (int p = 0; p < queued.length; p++) {
            int partition = p;
            total += partitions.withLock(p, () -> {
                Queued index = current(partition);
                Order order = index == null ? null : index.maps.get(map);
                return order == null ? 0 : order.byKey.size();
            });
        }
        return total;
    }

    /**
     * Takes the written keys off their queue, when the pending write is still the one stored. The
     * keys of a partition this member no longer serves are queued again at its primary: the batch
     * may have landed after the newer values stored there.
     */
    private void dequeue(String map, List<Due> written) {
        String queue = queueOf(map);
        Map<Integer, List<byte[]>> moved = new LinkedHashMap<>();
        for (Due d : written) {
            int p = d.partition();
            PartitionTable[] table = new PartitionTable[1];
            Backup backup = partitions.withLock(p, () -> {
                if (!partitions.serves(p)) {
                    moved.computeIfAbsent(p, x -> new ArrayList<>()).add(d.key());
                    return null;
                }
                Versioned current = store.get(p, queue, d.key());
                if (current == null
                        || current.removed()
                        || current.timestamp() != d.queued().timestamp()
                        || !current.writer().equals(d.queued().writer())) {
                    return null; // written again meanwhile: stays queued with its new value
                }
                Versioned removed =
                        new Versioned(null, Math.max(hybridClock.now(), current.timestamp() + 1), self.get());
                store.put(p, queue, d.key(), removed);
                Queued index = current(p);
                if (index != null) index.remove(map, ByteBuffer.wrap(d.key()));
                table[0] = partitions.table();
                return new Backup(queue, p, partitions.epoch(p), d.key(), removed);
            });
            if (backup != null) {
                List<Member> replicas = table[0].replicas(p);
                // no wait: a backup that misses it keeps the key queued and may store it again
                replication.write(replicas, backup, 1);
            }
        }
        if (!moved.isEmpty()) {
            synchronized (requeues) {
                moved.forEach((p, keys) -> requeues.add(new Requeue(map, p, keys)));
            }
            sendRequeues();
        }
    }

    /** Asks the primaries of the moment to queue again what a batch stored after its partition moved; keeps what fails. */
    private void sendRequeues() {
        List<Requeue> sending;
        synchronized (requeues) {
            if (requeues.isEmpty()) return;
            sending = List.copyOf(requeues);
            requeues.clear();
        }
        for (Requeue r : sending) {
            Member primary = partitions.table().primary(r.partition());
            Message answer;
            try {
                if (primary == null) {
                    answer = null;
                } else if (primary.uuid().equals(self.get())) {
                    answer = handleRequeue(r);
                } else {
                    answer = scheduler.await(messenger.request(primary.address(), r));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                answer = null;
            } catch (Exception e) {
                answer = null;
            }
            if (!(answer instanceof Ack)) {
                synchronized (requeues) {
                    requeues.add(r); // at the next flush, to the primary of the moment
                }
            }
        }
    }

    /**
     * On the partition's primary: queues again what the store must hold for each key, with a new version,
     * so that a batch of a former primary that landed late is overwritten, and a batch in flight here does
     * not take the key off its queue. That is the write still pending, else the value in memory or its
     * deletion. A key whose entry is transient, evicted, expired, cleared or purged is left: memory does not
     * tell its last stored value, and the store must keep it.
     */
    Message handleRequeue(Requeue r) {
        int p = r.partition();
        String map = r.map();
        MapStoreConfig config = settings.apply(map).store();
        if (config == null || !config.writeBehind()) {
            return new Ack(); // not queued here: nothing to repair
        }
        List<Backup> backups = new ArrayList<>();
        PartitionTable[] table = new PartitionTable[1];
        boolean served = partitions.withLock(p, () -> {
            if (!partitions.serves(p, map)) {
                return false;
            }
            long now = clock.millis();
            for (byte[] key : r.keys()) {
                Versioned value = store.get(p, map, key);
                Versioned queuedEntry = store.get(p, queueOf(map), key);
                byte[] last;
                if (queuedEntry != null && !queuedEntry.removed()) {
                    last = Pending.decode(queuedEntry.value()).value();
                } else if (value == null
                        || StoreMarks.isTransient(value)
                        || value.removed() && !StoreMarks.isDeletion(value)) {
                    continue;
                } else {
                    last = value.value();
                }
                long at = Math.max(hybridClock.now(), queuedEntry == null ? 0 : queuedEntry.timestamp() + 1);
                Versioned written = new Versioned(last, at, self.get());
                Versioned entry = enqueue(p, map, key, written, now);
                backups.add(new Backup(queueOf(map), p, partitions.epoch(p), key, entry));
            }
            table[0] = partitions.table();
            return true;
        });
        if (!served) {
            return new Failure("not the primary of partition " + p);
        }
        List<Member> replicas = table[0].replicas(p);
        for (Backup backup : backups) {
            replication.write(replicas, backup, 1);
        }
        return new Ack();
    }
}
