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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Compares the copies of each partition in the background and merges what differs. Only the active
 * primary starts a comparison. No network or digest work under the lock. A concurrent write can make
 * the snapshot stale: merge against the current version on both sides.
 *
 * <p>Each node keeps the leaves of its last tree per partition, with the change counts of {@link
 * TrackedStore} they were hashed at: a round rehashes only the ranges changed since, and reads no
 * entry at all when nothing changed. Every {@link #VERIFY_EVERY} rounds a partition is rehashed
 * whole on both sides, which catches what changed in the store without going through it.
 */
public final class AntiEntropy {
    /** A partition is rehashed whole once every this many rounds. */
    static final int VERIFY_EVERY = 10;

    /** The leaves of the last tree of a partition and the change counts they were hashed at. */
    private record Known(long[] changes, byte[] leaves) {}

    /** What a round compares: the items of the changed ranges, and the leaves kept from before. */
    private record Snapshot(long[] changes, List<MerkleTree.Item> items, Known known, boolean[] kept) {
        MerkleTree tree() {
            return new MerkleTree(items, known == null ? null : known.leaves(), kept);
        }
    }

    private final PartitionService partitions;
    private final PartitionStore store;
    private final TrackedStore tracked;
    private final Messenger messenger;
    private final Clock clock;
    private final AtomicReferenceArray<Known> known;
    private final AtomicBoolean running = new AtomicBoolean();
    private long round;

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
        this.known = new AtomicReferenceArray<>(partitions.partitionCount());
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
        try {
            long r = round++;
            for (int p = 0; p < partitions.partitionCount(); p++) repair(p, (p + r) % VERIFY_EVERY == 0);
        } finally {
            running.set(false);
        }
    }

    private void repair(int p, boolean verify) {
        PartitionTable table = partitions.table();
        if (!partitions.serves(p)) return;
        List<Member> copies = table.replicas(p);
        if (copies.size() < 2) return;
        long epoch = partitions.epoch(p);
        Snapshot snapshot = partitions.withLock(p, () -> current(p, table, epoch) ? snapshot(p, verify) : null);
        if (snapshot == null) return;
        var tree = snapshot.tree();
        known.set(p, new Known(snapshot.changes(), tree.leaves()));
        String primary = copies.getFirst().uuid();
        for (Member backup : copies.subList(1, copies.size())) {
            if (!current(p, table, epoch)) return;
            try {
                Message response =
                        messenger.call(backup.address(), new Compare(p, epoch, primary, tree.root(), verify));
                if (response instanceof Claim ahead && ahead.partition() == p && ahead.epoch() > partitions.epoch(p)) {
                    // Another primary served this backup meanwhile: take what it left before serving on.
                    partitions.resync(p);
                    return;
                }
                if (!(response instanceof Leaves leaves)) continue;
                List<Integer> differences = tree.differences(leaves.hashes());
                Map<Integer, List<EntryVersion>> versions =
                        partitions.withLock(p, () -> versions(p, new HashSet<>(differences)));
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
     * Caller holds the lock. The change counts of the partition, and the versions of the entries of
     * the ranges changed since the last tree (all of them with {@code verify}), with the value of
     * each entry whose digest the store does not keep: hashed later, outside the lock. Blocks are
     * not read. Nothing is read when no range changed.
     */
    private Snapshot snapshot(int p, boolean verify) {
        long[] changes = tracked.changes(p);
        Known before = verify ? null : known.get(p);
        boolean[] kept = new boolean[MerkleTree.FANOUT];
        boolean changed = false;
        for (int i = 0; i < kept.length; i++) {
            kept[i] = before != null && before.changes()[i] == changes[i];
            changed |= !kept[i];
        }
        List<MerkleTree.Item> items = new ArrayList<>();
        if (changed) {
            store.forEachVersion(p, v -> {
                if (kept[MerkleTree.range(v.map(), v.key())]) {
                    return;
                }
                if (v.removed() || v.digest() != null) {
                    items.add(new MerkleTree.Item(v, null));
                    return;
                }
                Versioned value = store.get(p, v.map(), v.key());
                if (value != null && !value.removed()) {
                    items.add(new MerkleTree.Item(v, value.value()));
                }
            });
        }
        return new Snapshot(changes, items, before, kept);
    }

    /** Caller holds the lock. The versions of the entries of {@code ranges}, by range. */
    private Map<Integer, List<EntryVersion>> versions(int p, Set<Integer> ranges) {
        Map<Integer, List<EntryVersion>> byRange = new HashMap<>();
        if (ranges.isEmpty()) return byRange;
        store.forEachVersion(p, v -> {
            int range = MerkleTree.range(v.map(), v.key());
            if (ranges.contains(range))
                byRange.computeIfAbsent(range, r -> new ArrayList<>()).add(v);
        });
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
     * Answers the leaves of this backup when its root differs, and a {@link Claim} of the epoch it knows
     * when that is above the primary's: the primary then syncs again before any comparison.
     */
    private Message compare(Compare request) {
        int p = request.partition();
        long epoch = partitions.withLock(p, () -> backs(p, request.primary()) ? partitions.epoch(p) : 0L);
        if (epoch > request.epoch()) return new Claim(p, epoch);
        Snapshot snapshot = partitions.withLock(
                p, () -> accepts(p, request.primary(), request.epoch()) ? snapshot(p, request.verify()) : null);
        if (snapshot == null) return new Ack();
        var local = snapshot.tree();
        known.set(p, new Known(snapshot.changes(), local.leaves()));
        return Arrays.equals(local.root(), request.root()) ? new Ack() : new Leaves(local.leaves());
    }

    private Message exchange(Exchange request) {
        int p = request.partition();
        return partitions.withLock(p, () -> {
            if (!accepts(p, request.primary(), request.epoch())) return new Ack();
            merge(p, request.range(), request.entries(), true);
            if (!request.page()) return new Ack();
            List<EntryVersion> range =
                    new ArrayList<>(versions(p, Set.of(request.range())).getOrDefault(request.range(), List.of()));
            range.sort(ORDER);
            int from = 0;
            if (request.afterMap() != null) {
                EntryVersion after =
                        new EntryVersion(request.afterMap(), request.afterKey(), 0, "", Expiry.NONE, true, 0, null);
                while (from < range.size() && ORDER.compare(range.get(from), after) <= 0) from++;
            }
            int end = from;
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
