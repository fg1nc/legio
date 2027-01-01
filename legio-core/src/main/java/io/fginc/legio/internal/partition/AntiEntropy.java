package io.fginc.legio.internal.partition;

import io.fginc.legio.Member;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionMessages.Claim;
import io.fginc.legio.internal.partition.PartitionMessages.Compare;
import io.fginc.legio.internal.partition.PartitionMessages.Copy;
import io.fginc.legio.internal.partition.PartitionMessages.Exchange;
import io.fginc.legio.internal.partition.PartitionMessages.Leaves;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * Compares the copies of each partition in the background and merges what differs. Only the active
 * primary starts a comparison. No network work under the lock, which is never held for more than a slice of
 * the partition ({@link PartitionScan}). A concurrent write can make what was compared stale: merge against
 * the current version on both sides.
 *
 * <p>A round compares the digests {@link TrackedStore} keeps up to date: it reads no entry while they match,
 * and then only looks for the entries of the ranges that differ. Every {@link #VERIFY_EVERY} rounds a partition
 * is read whole on both sides, values included: that finds what changed in the store without going through it,
 * and puts the digests right.
 */
public final class AntiEntropy {
    /** A partition is read whole once every this many rounds. */
    static final int VERIFY_EVERY = 10;

    private final PartitionService partitions;
    private final PartitionStore store;
    private final TrackedStore tracked;
    private final Messenger messenger;
    private final Clock clock;
    private final AtomicBoolean running = new AtomicBoolean();
    private long round;
    /** When the round under way started, {@code null} between two rounds, and how long the last one took. */
    private volatile Long startedAt;

    private volatile long lastNanos;

    /**
     * @param store   the store the node reads and writes
     * @param tracked the store below it that counts the changes; every change of {@code store} goes
     *                through it
     */
    public AntiEntropy(
            PartitionService partitions, PartitionStore store, TrackedStore tracked, Messenger messenger, Clock clock) {
        this.partitions = partitions;
        this.store = store;
        this.tracked = tracked;
        this.messenger = messenger;
        this.clock = clock;
        messenger.register(Compare.TYPE, this::compare);
        messenger.register(Leaves.TYPE);
        messenger.register(Exchange.TYPE, this::exchange);
    }

    /**
     * Compare each local primary against its own backups; a failed pair retries next round. Returns
     * at once while an earlier round still runs.
     */
    public void repair() {
        if (!running.compareAndSet(false, true)) return;
        long start = clock.nanos();
        startedAt = start;
        try {
            long r = round++;
            for (int p = 0; p < partitions.partitionCount(); p++) repair(p, (p + r) % VERIFY_EVERY == 0);
        } finally {
            lastNanos = clock.nanos() - start;
            startedAt = null;
            running.set(false);
        }
    }

    /** How long the last round took, or the one under way once it has taken longer; zero before the first. */
    public Duration roundTime() {
        Long start = startedAt;
        return Duration.ofNanos(start == null ? lastNanos : Math.max(lastNanos, clock.nanos() - start));
    }

    private void repair(int p, boolean verify) {
        PartitionTable table = partitions.table();
        if (!partitions.serves(p)) return;
        List<Member> copies = table.replicas(p);
        if (copies.size() < 2) return;
        long epoch = partitions.epoch(p);
        byte[] mine = digests(p, verify, () -> current(p, table, epoch));
        if (mine == null) return;
        String primary = copies.getFirst().uuid();
        for (Member backup : copies.subList(1, copies.size())) {
            if (!current(p, table, epoch)) return;
            try {
                Message response = messenger.call(backup.address(), new Compare(p, epoch, primary, mine, verify));
                if (response instanceof Claim ahead && ahead.partition() == p && ahead.epoch() > partitions.epoch(p)) {
                    // Another primary served this backup meanwhile: take what it left before serving on.
                    partitions.resync(p);
                    return;
                }
                if (!(response instanceof Leaves leaves)) continue;
                List<Integer> differences = MerkleTree.differences(mine, leaves.hashes());
                Map<Integer, List<EntryVersion>> versions = versions(p, new HashSet<>(differences));
                for (int range : differences) {
                    if (!exchange(p, table, epoch, primary, backup, range, versions.getOrDefault(range, List.of()))) {
                        return;
                    }
                }
            } catch (IOException unavailable) {
                // SWIM may replace this backup before the next round.
                if (Thread.currentThread().isInterrupted()) return;
            }
        }
    }

    /**
     * Merges range {@code range} of partition {@code p} with {@code backup}, in pieces: this copy's
     * entries first, the last of them with the request for the backup's first page, then the
     * backup's next pages. A range that fits in one piece takes one request. False when this member
     * stopped being the primary of that epoch on the way.
     */
    private boolean exchange(
            int p, PartitionTable table, long epoch, String primary, Member backup, int range, List<EntryVersion> mine)
            throws IOException {
        List<StoredEntry> entries = List.of();
        for (int from = 0; from < mine.size(); ) {
            if (!current(p, table, epoch)) return false;
            int end = Transfers.cut(mine, from);
            List<EntryVersion> piece = mine.subList(from, end);
            entries = partitions.withLock(p, () -> load(p, piece));
            from = end;
            if (from < mine.size()) {
                messenger.call(backup.address(), new Exchange(p, epoch, primary, range, entries, false, null, null));
            }
        }
        String afterMap = null;
        byte[] afterKey = null;
        while (true) {
            if (!current(p, table, epoch)) return false;
            Message answer = messenger.call(
                    backup.address(), new Exchange(p, epoch, primary, range, entries, true, afterMap, afterKey));
            entries = List.of();
            if (!(answer instanceof Copy copy) || copy.partition() != p || copy.epoch() != epoch) {
                return true; // the backup no longer takes part: the next round tries again
            }
            partitions.withLock(p, () -> {
                if (current(p, table, epoch) && merge(p, range, copy.entries(), false)) {
                    partitions.rewritten(p);
                }
            });
            if (copy.last() || copy.entries().isEmpty()) {
                return true;
            }
            StoredEntry last = copy.entries().getLast();
            afterMap = last.map();
            afterKey = last.key();
        }
    }

    private boolean current(int p, PartitionTable table, long epoch) {
        return partitions.table() == table && partitions.serves(p) && partitions.epoch(p) == epoch;
    }

    private boolean accepts(int p, String primary, long epoch) {
        return backs(p, primary) && partitions.acceptsFrom(p, epoch);
    }

    /** Whether this node holds an active backup of the partition, whose primary is {@code primary}. */
    private boolean backs(int p, String primary) {
        Member owner = partitions.table().primary(p);
        return owner != null
                && owner.uuid().equals(primary)
                && !partitions.isPrimary(p)
                && partitions.state(p) == ReplicaState.ACTIVE;
    }

    /**
     * The digests of this copy, range after range: those kept up to date with the writes, or with {@code verify}
     * the leaves of a tree of every entry and its value. {@code null} once {@code valid}, tested under the lock,
     * is false, or while another comparison reads the same partition.
     */
    private byte[] digests(int p, boolean verify, BooleanSupplier valid) {
        byte[][] known = {null};
        PartitionScan scan = partitions.withLock(p, () -> {
            if (!valid.getAsBoolean()) return null;
            if (!verify) known[0] = tracked.digests(p);
            return known[0] != null ? null : tracked.scan(p, verify);
        });
        if (scan == null) return known[0];
        try {
            while (true) {
                Boolean over = partitions.withLock(p, () -> valid.getAsBoolean() ? (Boolean) scan.read() : null);
                if (over == null) return null;
                if (over) return verify ? scan.tree().leaves() : scan.digests();
                scan.hash();
            }
        } finally {
            partitions.withLock(p, () -> tracked.close(p));
        }
    }

    /**
     * The versions of the entries of {@code ranges}, by range, read slice by slice: an entry changed meanwhile
     * can be missing or there twice, and one the store moved can be missing. The next round finds it.
     */
    private Map<Integer, List<EntryVersion>> versions(int p, Set<Integer> ranges) {
        Map<Integer, List<EntryVersion>> byRange = new HashMap<>();
        if (ranges.isEmpty()) return byRange;
        for (String map : partitions.withLock(p, () -> store.maps(p))) {
            long[] cursor = {0};
            do {
                partitions.withLock(p, () -> {
                    cursor[0] = store.forEachVersion(p, map, cursor[0], PartitionScan.STEP, v -> {
                        int range = MerkleTree.range(v.map(), v.key());
                        if (ranges.contains(range))
                            byRange.computeIfAbsent(range, r -> new ArrayList<>())
                                    .add(v);
                    });
                });
            } while (cursor[0] != 0);
        }
        byRange.values().forEach(range -> range.sort(Floors.FIRST));
        return byRange;
    }

    /** Caller holds the lock. The current entries of {@code versions}' keys, bytes included. */
    private List<StoredEntry> load(int p, List<EntryVersion> versions) {
        List<StoredEntry> entries = new ArrayList<>(versions.size());
        for (EntryVersion v : versions) {
            Versioned value = store.get(p, v.map(), v.key());
            if (value != null) entries.add(new StoredEntry(v.map(), v.key(), value));
        }
        return entries;
    }

    /**
     * Answers the digests of this backup when they differ, and a {@link Claim} of the epoch it knows
     * when that is above the primary's: the primary then syncs again before any comparison.
     */
    private Message compare(Compare request) {
        int p = request.partition();
        long epoch = partitions.withLock(p, () -> backs(p, request.primary()) ? partitions.epoch(p) : 0L);
        if (epoch > request.epoch()) return new Claim(p, epoch);
        byte[] mine = digests(p, request.verify(), () -> accepts(p, request.primary(), request.epoch()));
        if (mine == null || Arrays.equals(mine, request.digests())) return new Ack();
        return new Leaves(mine);
    }

    private Message exchange(Exchange request) {
        int p = request.partition();
        BooleanSupplier accepted = () -> accepts(p, request.primary(), request.epoch());
        boolean merged = partitions.withLock(p, () -> {
            if (!accepted.getAsBoolean()) return false;
            merge(p, request.range(), request.entries(), true);
            return true;
        });
        if (!merged || !request.page()) return new Ack();
        List<EntryVersion> range =
                new ArrayList<>(versions(p, Set.of(request.range())).getOrDefault(request.range(), List.of()));
        range.sort(ORDER);
        int from = 0;
        if (request.afterMap() != null) {
            EntryVersion after =
                    new EntryVersion(request.afterMap(), request.afterKey(), 0, "", Expiry.NONE, true, 0, null);
            while (from < range.size() && ORDER.compare(range.get(from), after) <= 0) from++;
        }
        int first = from;
        return partitions.withLock(p, () -> {
            if (!accepted.getAsBoolean()) return new Ack();
            int end = first;
            List<StoredEntry> entries = List.of();
            while (entries.isEmpty() && end < range.size()) { // a piece whose entries all went: the next one
                int start = end;
                end = Transfers.cut(range, start);
                entries = load(p, range.subList(start, end));
            }
            return new Copy(p, request.epoch(), entries, Map.of(), List.of(), end >= range.size(), false);
        });
    }

    /** The order the pieces of a range go in: the floors, then by map and key. */
    private static final Comparator<EntryVersion> ORDER =
            Floors.FIRST.thenComparing(EntryVersion::map).thenComparing(EntryVersion::key, Arrays::compareUnsigned);

    /**
     * At an identical stamp an expiry marker wins, unless the primary has yet to expire its entry itself;
     * use primary bytes to heal a damaged live copy.
     * Whether an entry changed.
     */
    private boolean merge(int p, int range, List<StoredEntry> entries, boolean fromPrimary) {
        boolean[] changed = {false};
        store.inBatch(p, () -> changed[0] = mergeEach(p, range, entries, fromPrimary));
        return changed[0];
    }

    private boolean mergeEach(int p, int range, List<StoredEntry> entries, boolean fromPrimary) {
        boolean changed = false;
        long now = clock.millis();
        for (StoredEntry e : entries) {
            if (MerkleTree.range(e) != range) continue;
            if (e.map().equals(Floors.MAP)) {
                changed |= partitions.floors().raise(p, e.key(), e.value());
                continue;
            }
            if (partitions.partitionOf(e.key()) != p || partitions.floors().cover(p, e.map(), e.key(), e.value()))
                continue;
            Versioned old = store.get(p, e.map(), e.key());
            Versioned next = e.value();
            if (!fromPrimary && PartitionService.expiresHere(old, next, now)) continue;
            Conflicts conflicts = partitions.conflicts();
            if (conflicts.resolves(e.map())) {
                Versioned kept = conflicts.resolve(p, e.map(), e.key(), old, next);
                if (kept != old) {
                    store.put(p, e.map(), e.key(), kept);
                    changed = true;
                }
                continue;
            }
            if (old == null
                    || next.supersedes(old)
                    || (!old.supersedes(next)
                            && !old.removed()
                            && (next.removed()
                                    || fromPrimary
                                            && (!Arrays.equals(next.value(), old.value())
                                                    || !next.expiry().equals(old.expiry()))))) {
                store.put(p, e.map(), e.key(), next);
                changed = true;
            }
        }
        return changed;
    }
}
