package io.fginc.legio.internal.partition;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.MaintenancePreview.Destination;
import io.fginc.legio.Member;
import io.fginc.legio.PlacementInfo;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.Topology;
import io.fginc.legio.internal.cluster.ClusterView;
import io.fginc.legio.internal.cluster.EntryAttribute;
import io.fginc.legio.internal.cluster.Loss;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.cluster.MembershipListener;
import io.fginc.legio.internal.cluster.PersistenceAttribute;
import io.fginc.legio.internal.cluster.TopologyAttribute;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionMessages.Claim;
import io.fginc.legio.internal.partition.PartitionMessages.Copy;
import io.fginc.legio.internal.partition.PartitionMessages.Digest;
import io.fginc.legio.internal.partition.PartitionMessages.HandOff;
import io.fginc.legio.internal.partition.PartitionMessages.Leaves;
import io.fginc.legio.internal.partition.PartitionMessages.Pull;
import io.fginc.legio.internal.partition.PartitionMessages.ReadRepair;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Where each partition lives, and the state of this node's copy of each: {@link ReplicaState#SYNCING},
 * {@link ReplicaState#ACTIVE}, {@link ReplicaState#LEAVING}, or none.
 *
 * <p><b>Owners.</b> Every node computes the same {@link PartitionTable} from the same view (rendezvous
 * hashing): no election. The first replica is the primary.
 *
 * <p><b>Joining a partition.</b> On a view change, a node that becomes a replica of a partition, or
 * that is its primary while its set of replicas changed, turns its copy {@code SYNCING} and pulls the
 * copies of every member that is a replica in its previous or its new table ({@link Pull}), merging
 * them entry by entry (the latest write wins, {@link Versioned#supersedes}). Once each answered or
 * timed out (half a call timeout), the copy is {@code ACTIVE}. A primary serves only an active copy:
 * {@link #awaitReady} lets an operation wait for it.
 *
 * <p><b>Epochs.</b> Each copy knows the highest epoch it has seen for its partition. A primary that
 * finishes its sync takes that epoch plus one and tells the other replicas ({@link Claim}) before it
 * serves, so that a later primary, which pulls from them, takes a higher one. The epoch grows at each
 * change of the replica set, and the owner that applies a change is the one the shared table names,
 * so no vote is needed. Every
 * message about the partition carries the sender's epoch, and every receiver keeps the highest. A
 * backup rejects a write of a lower epoch before comparing timestamps ({@link BackupVerdict#STALE}).
 * The stale primary resyncs ({@link #resync}). The backup pulls from its current primary as well:
 * the refused write may be missing here, even after the primary has reclaimed the partition.
 *
 * <p><b>Members that served apart.</b> A member may hold entries this node lacks: it formed a cluster of its
 * own, restarted alone, or was cut off ({@link #outsiders}). Every copy here then pulls from it, {@code
 * SYNCING}, whether the replicas change or not. A node that the others declared dead may have noticed
 * nothing itself: its copies learn of it by an epoch they never heard of ({@link #catchUp}).
 *
 * <p><b>Leaving a partition.</b> A node that is no longer a replica but still holds data turns its
 * copy {@code LEAVING}: it sends the copy to every owner of its current table ({@link HandOff}),
 * again at each view change and every {@link #handOff()} run, until each owner has acknowledged the
 * copy as it is now; only then is it dropped. A receiver acknowledges only once it keeps the data
 * (as an owner, or as a {@code LEAVING} holder that hands it on itself). So a copy is never dropped
 * before the owners of a view have it, whatever order the nodes learn the views in.
 *
 * <p><b>Leaving the cluster.</b> A graceful leave ({@link #leaving}) hands every copy to its owners
 * in the view without this node. From then on this node is {@link #departing()}: it refuses every
 * hand-off, so a receiver that is not an owner yet keeps the copy {@code LEAVING} instead of giving
 * it back, and hands it on once its view no longer counts this node; its primaries take no more
 * writes, which would leave with it; and it abandons the copies it was still pulling.
 *
 * <p>Every access to a partition's stored entries goes through {@link #withLock}, which is what
 * makes single-key operations atomic and keeps {@link PartitionStore} calls serialized per partition.
 */
public final class PartitionService implements MembershipListener {

    private static final System.Logger LOG = System.getLogger(PartitionService.class.getName());

    /**
     * The highest epoch a member takes from a peer. Epochs grow by one per change of primary; one
     * above it comes from a faulty or forged peer, and taking it would make the primary's writes
     * refused, then its epoch overflow.
     */
    static final long MAX_EPOCH = 1L << 62;

    /** What a backup answers to a write it was sent; see {@link #applyBackup}. */
    public enum BackupVerdict {
        /** Stored, from a primary of the current epoch or a later one. */
        ACCEPTED,
        /** Rejected before storage: the backup knows a higher epoch. */
        STALE,
        /** Not stored: the receiver is not a replica of the partition. */
        NOT_REPLICA
    }

    /** This node's copy of one partition; also the partition's lock. */
    private static final class Slot {
        /** {@code null}: holds nothing. */
        ReplicaState state;
        /** The members its last sync round pulls from. */
        List<Member> sources = List.of();
        /** Highest epoch seen for the partition. */
        long epoch;
        /** Grows at each change merged into the copy; a hand-off acknowledged at an older version is stale. */
        long version;
        /** Current sync round; answers of an older round still merge but do not finish the sync. */
        long round;
        /** The primary holds writes that the current pull may have missed: pull from it once more. */
        boolean pullAgain;
        /**
         * Until then ({@link Clock#nanos}), a claim makes this backup pull from its primary once more: the
         * primary served apart from this node, and may have written without this copy until that claim.
         */
        long recheckUntil;
        /** Completes when the copy leaves {@code SYNCING}. */
        CompletableFuture<Void> ready = CompletableFuture.completedFuture(null);
        /** While {@code LEAVING}: version each owner acknowledged, by uuid. */
        final Map<String, Long> delivered = new HashMap<>();
        /** While {@code LEAVING}: a hand-off is in flight. */
        boolean handing;
        /** Latest event known by map: given out here as primary, or heard from one. */
        final Map<String, EventMark> eventMarks = new HashMap<>();
        /** As primary: the epoch this node claimed, which numbers its events; 0 before any claim. */
        long eventEpoch;
        /** As primary: events given out in {@link #eventEpoch}, by map. */
        final Map<String, Long> eventSeqs = new HashMap<>();
        /** As primary: {@link #eventMarks} when this node claimed {@link #eventEpoch}. */
        Map<String, EventMark> eventPriors = Map.of();
        /**
         * Entries a sync could not store here (store full), by map: unknown to this copy until a
         * later pass stores them. A key in it is not served, and the copy does not count as one.
         */
        final Map<String, Set<ByteBuffer>> missing = new HashMap<>();
        /** Entries refused during the pass over the sources under way, by map. */
        final Map<String, Set<ByteBuffer>> refused = new HashMap<>();

        boolean lacks() {
            return !missing.isEmpty();
        }

        void refuse(String map, byte[] key) {
            ByteBuffer k = ByteBuffer.wrap(key);
            missing.computeIfAbsent(map, m -> new HashSet<>()).add(k);
            refused.computeIfAbsent(map, m -> new HashSet<>()).add(k);
        }

        void know(String map, byte[] key) {
            Set<ByteBuffer> keys = missing.get(map);
            if (keys != null && keys.remove(ByteBuffer.wrap(key)) && keys.isEmpty()) {
                missing.remove(map);
            }
        }

        /** Ends a pass: what was missing and no source offered again is held by none of them. */
        int endPass() {
            int dropped = 0;
            for (var it = missing.entrySet().iterator(); it.hasNext(); ) {
                var e = it.next();
                Set<ByteBuffer> still = refused.getOrDefault(e.getKey(), Set.of());
                int before = e.getValue().size();
                e.getValue().retainAll(still);
                dropped += before - e.getValue().size();
                if (e.getValue().isEmpty()) it.remove();
            }
            refused.clear();
            return dropped;
        }

        void noteEvent(String map, EventMark mark) {
            if (mark.seq() > 0) {
                eventMarks.merge(map, mark, EventMark::max);
            }
        }
    }

    private final LegioConfig config;
    private final Member self;
    private final Membership membership;
    private final PartitionStore store;
    private final Clock clock;
    private final Scheduler scheduler;
    private final Messenger messenger;
    private final Slot[] slots;
    private final AtomicLong rounds = new AtomicLong();
    private volatile PartitionTable table;
    private volatile Handover handover = Handover.NONE;
    private volatile Conflicts conflicts = Conflicts.NONE;
    private final Floors floors;
    private volatile Restart restart;
    /** Set once this node starts a graceful leave: it takes no copy any more, it only gives its own. */
    private volatile boolean departing;
    /** The copies this node gives out in chunks. */
    private final Transfers transfers;
    /** The copies this node pulls and pushes, a few at a time. */
    private final CopyTransfers copyTransfers;

    private final AtomicLong transferIds = new AtomicLong();

    /** Transfers of copies that run at once on a member. */
    static final int PARALLEL_TRANSFERS = 32;

    public PartitionService(
            LegioConfig config,
            Membership membership,
            PartitionStore store,
            Scheduler scheduler,
            Messenger messenger,
            Clock clock) {
        this.config = config;
        this.self = membership.self();
        this.membership = membership;
        this.store = store;
        this.clock = clock;
        this.floors = new Floors(store, clock::millis, config.tombstoneTtl().toMillis());
        this.scheduler = scheduler;
        this.messenger = messenger;
        this.slots = new Slot[config.partitionCount()];
        for (int i = 0; i < slots.length; i++) {
            slots[i] = new Slot();
            slots[i].recheckUntil = clock.nanos();
        }
        this.table = PartitionTable.empty(config.partitionCount());
        if (config.topology().declared()) {
            topologies.put(self.uuid(), config.topology());
        }
        this.transfers = new Transfers(scheduler, config.callTimeout().multipliedBy(2));
        long idBase = (long) self.uuid().hashCode() << 32;
        this.copyTransfers = new CopyTransfers(
                messenger,
                scheduler,
                pullTimeout(),
                PARALLEL_TRANSFERS,
                () -> idBase + transferIds.incrementAndGet(),
                uuid -> currentView.contains(uuid));
    }

    /** How this member, which keeps persistent maps, comes back; once, before it joins. */
    public void restartWith(Restart restart) {
        this.restart = restart;
    }

    /** How this member comes back; {@code null} when it keeps no persistent map. */
    public Restart restart() {
        return restart;
    }

    /** What this member passes with its copies, and adopts from those it receives. */
    public void handOverWith(Handover handover) {
        this.handover = handover;
    }

    /** How the maps with their own rule settle two copies of an entry; {@link Conflicts#NONE} by default. */
    public void resolveConflictsWith(Conflicts conflicts) {
        this.conflicts = conflicts;
    }

    /** The destroyed objects, whose entries no copy takes back. */
    public Floors floors() {
        return floors;
    }

    /** How the maps with their own rule settle two copies of an entry. */
    public Conflicts conflicts() {
        return conflicts;
    }

    public void registerHandlers() {
        messenger.register(Copy.TYPE);
        messenger.register(Leaves.TYPE);
        messenger.register(HandOff.TYPE, this::receiveHandOff);
        messenger.register(Pull.TYPE, this::handlePull);
        messenger.register(Digest.TYPE, this::handleDigest);
        messenger.register(Claim.TYPE, this::handleClaim);
        messenger.register(ReadRepair.TYPE, this::handleReadRepair);
    }

    // --- ownership ----------------------------------------------------------------------------

    public int partitionCount() {
        return slots.length;
    }

    public int partitionOf(byte[] key) {
        return PartitionTable.partitionOf(key, slots.length);
    }

    public PartitionTable table() {
        return table;
    }

    public boolean isPrimary(int partition) {
        return isSelf(table.primary(partition));
    }

    /** True when this node is the partition's primary and its copy is active: it may serve the partition now. */
    public boolean serves(int partition) {
        Slot slot = slots[partition];
        synchronized (slot) {
            return !membership.inMaintenance() && isPrimary(partition) && slot.state == ReplicaState.ACTIVE;
        }
    }

    /**
     * True when this node may serve {@code map} on the partition now: {@link #serves(int)}, and the
     * persistent maps wait for the restart of the cluster ({@link Restart}).
     */
    public boolean serves(int partition, String map) {
        Restart r = restart;
        return serves(partition) && (r == null || r.allows(map, partition));
    }

    /**
     * True once this node started a graceful leave. Its copies are handed over by then: a write it
     * stored now would leave with it, so a primary takes none (the caller asks again until the
     * others count it gone); reads are still served.
     */
    public boolean departing() {
        return departing;
    }

    /** State of this node's copy; {@code null} when it holds none. */
    public ReplicaState state(int partition) {
        Slot slot = slots[partition];
        synchronized (slot) {
            return slot.state;
        }
    }

    /**
     * Whether this node's copy lacks {@code key} of {@code map}: a sync could not store it (store
     * full), so its value is unknown here until a later pass stores it. Such a key is not served,
     * but for a write that does not depend on the value before it.
     */
    public boolean lacks(int partition, String map, byte[] key) {
        Slot slot = slots[partition];
        synchronized (slot) {
            Set<ByteBuffer> keys = slot.missing.get(map);
            return keys != null && keys.contains(ByteBuffer.wrap(key));
        }
    }

    /** Whether this node's copy lacks entries of {@code map} ({@link #lacks(int, String, byte[])}). */
    public boolean lacks(int partition, String map) {
        Slot slot = slots[partition];
        synchronized (slot) {
            return slot.missing.containsKey(map);
        }
    }

    /** The value of {@code key} is known here again: written by this primary, or the map cleared. */
    public void known(int partition, String map, byte[] key) {
        Slot slot = slots[partition];
        synchronized (slot) {
            slot.know(map, key);
        }
    }

    /** The keys of {@code map} this node's copy lacks ({@link #lacks(int, String, byte[])}). */
    public List<byte[]> lacking(int partition, String map) {
        Slot slot = slots[partition];
        synchronized (slot) {
            Set<ByteBuffer> keys = slot.missing.get(map);
            if (keys == null) return List.of();
            List<byte[]> out = new ArrayList<>(keys.size());
            for (ByteBuffer k : keys) {
                byte[] b = new byte[k.remaining()];
                k.duplicate().get(b);
                out.add(b);
            }
            return out;
        }
    }

    /** {@code map} was cleared on this copy: none of its entries is lacking any more. */
    public void cleared(int partition, String map) {
        Slot slot = slots[partition];
        synchronized (slot) {
            slot.missing.remove(map);
            slot.refused.remove(map);
        }
    }

    /** Highest epoch this node has seen for the partition; what a primary stamps its writes with. */
    public long epoch(int partition) {
        Slot slot = slots[partition];
        synchronized (slot) {
            return slot.epoch;
        }
    }

    /** The copies this node holds, with their state and epoch, by partition. */
    public List<CopyStatus> copies() {
        // The journal rejects every persistent change after a failed sync. This report is
        // partition-wide: no active copy here can vouch for all maps until the member restarts.
        // Leave the actual replica states alone so reads and hand-offs can still proceed.
        Restart r = restart;
        boolean journalFailed = r != null && r.journalFailed();
        List<CopyStatus> copies = new ArrayList<>();
        for (int p = 0; p < slots.length; p++) {
            Slot slot = slots[p];
            synchronized (slot) {
                if (slot.state != null && !(journalFailed && slot.state == ReplicaState.ACTIVE)) {
                    // A copy that lacks entries is still being filled: it does not count as a copy yet.
                    ReplicaState reported =
                            slot.state == ReplicaState.ACTIVE && slot.lacks() ? ReplicaState.SYNCING : slot.state;
                    copies.add(new CopyStatus(p, reported, slot.epoch));
                }
            }
        }
        return copies;
    }

    /** Runs {@code action} while holding the partition's lock. */
    public <T> T withLock(int partition, Supplier<T> action) {
        synchronized (slots[partition]) {
            return action.get();
        }
    }

    public void withLock(int partition, Runnable action) {
        synchronized (slots[partition]) {
            action.run();
        }
    }

    /**
     * Waits until this node's copy of the partition is no longer {@code SYNCING}, at most a call
     * timeout. Returns at once when it is not syncing, and once this node is {@link #departing()}: its
     * copy will not serve. Check {@link #serves} afterwards.
     */
    public void awaitReady(int partition) {
        Slot slot = slots[partition];
        CompletableFuture<Void> ready;
        synchronized (slot) {
            ready = slot.ready;
        }
        if (departing || ready.isDone()) {
            return;
        }
        try {
            scheduler.await(ready, config.callTimeout());
        } catch (TimeoutException e) {
            LOG.log(System.Logger.Level.DEBUG, () -> "Partition " + partition + " still syncing");
        } catch (ExecutionException e) {
            // never completed exceptionally
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Stores a write the primary sent to this backup, if this node is a replica; see
     * {@link BackupVerdict}. A replica keeps the highest epoch it hears of, and the latest event
     * mark ({@code event}, {@link EventMark#NONE} for a write without event).
     */
    public BackupVerdict applyBackup(
            int partition, String map, byte[] key, Versioned value, long epoch, EventMark event) {
        if (refused(partition, epoch, "a backup")) {
            return BackupVerdict.STALE;
        }
        Slot slot = slots[partition];
        synchronized (slot) {
            if (membership.inMaintenance() || slot.state != ReplicaState.SYNCING && slot.state != ReplicaState.ACTIVE) {
                return BackupVerdict.NOT_REPLICA;
            }
            if (epoch < slot.epoch) {
                Member primary = table.primary(partition);
                if (primary != null && !isSelf(primary)) {
                    if (slot.state == ReplicaState.SYNCING) {
                        slot.pullAgain = true;
                    } else {
                        pullPrimary(partition, slot, primary);
                    }
                }
                return BackupVerdict.STALE;
            }
            boolean stored = storeIfNewer(partition, slot, map, key, value, false);
            slot.epoch = epoch;
            slot.noteEvent(map, event);
            if (stored) {
                rewritten(partition); // only when this member serves it: a primary of the other side wrote
            }
            return BackupVerdict.ACCEPTED;
        }
    }

    /**
     * The resolver may prefer an older write. A delayed repair must never reintroduce it after a
     * new write, an expiry or a change of primary. Even the observed version may have acquired
     * different bytes in a merge, so let the resolver settle the two copies again under the lock.
     */
    private Message handleReadRepair(ReadRepair repair) {
        int p = repair.partition();
        if (refused(p, repair.epoch(), "a read repair") || partitionOf(repair.key()) != p) return new Ack();
        Slot slot = slots[p];
        synchronized (slot) {
            Member primary = table.primary(p);
            if (membership.inMaintenance()
                    || slot.state != ReplicaState.ACTIVE
                    || slot.epoch != repair.epoch()
                    || primary == null
                    || isSelf(primary)
                    || !primary.uuid().equals(repair.primary())
                    || !conflicts.resolves(repair.map())) return new Ack();
            Versioned current = store.get(p, repair.map(), repair.key());
            if (current != null
                    && current.timestamp() == repair.observedTime()
                    && current.writer().equals(repair.observedWriter())
                    && current.removed() == repair.observedRemoval()
                    && current.supersedes(repair.winner())) {
                storeIfNewer(p, slot, repair.map(), repair.key(), repair.winner(), true);
            }
        }
        return new Ack();
    }

    /**
     * A rejected write may already have been acknowledged by the current primary. Do not count
     * this backup as complete until it has pulled from that primary. Never apply the rejected
     * message itself: it may have come from a former owner. Caller holds the lock.
     */
    private void pullPrimary(int partition, Slot slot, Member primary) {
        List<Member> sources = List.of(primary);
        long round = startSync(slot, sources);
        scheduler.execute("partition-sync", () -> pull(partition, round, sources));
    }

    /**
     * Gives out the next event of {@code map} in the partition, as its primary: numbered in the
     * epoch this node claimed, one sequence per map. Caller holds the lock, so events are numbered
     * in the order of the writes.
     */
    public EventPosition nextEvent(int partition, String map) {
        Slot slot = slots[partition];
        synchronized (slot) {
            EventPosition next = nextHint(partition, map);
            slot.noteEvent(map, next.mark());
            return next;
        }
    }

    /**
     * A place as {@link #nextEvent} gives, for what no listener is owed: it is not recorded, so that the next
     * primary does not expect the subscribers to have seen it. Caller holds the lock.
     */
    public EventPosition nextHint(int partition, String map) {
        Slot slot = slots[partition];
        synchronized (slot) {
            long seq = slot.eventSeqs.merge(map, 1L, Long::sum);
            return new EventPosition(
                    new EventMark(slot.eventEpoch, seq), slot.eventPriors.getOrDefault(map, EventMark.NONE));
        }
    }

    /** The last event of {@code map} given out here as primary (seq 0: none yet in this epoch). */
    public EventPosition lastEvent(int partition, String map) {
        Slot slot = slots[partition];
        synchronized (slot) {
            return new EventPosition(
                    new EventMark(slot.eventEpoch, slot.eventSeqs.getOrDefault(map, 0L)),
                    slot.eventPriors.getOrDefault(map, EventMark.NONE));
        }
    }

    /** The latest event of {@code map} known here, given out as primary or heard from one. */
    public EventMark knownEvent(int partition, String map) {
        Slot slot = slots[partition];
        synchronized (slot) {
            return slot.eventMarks.getOrDefault(map, EventMark.NONE);
        }
    }

    /** Records the latest event of {@code map} heard from a primary (with an expiry or an eviction). */
    public void noteEvent(int partition, String map, EventMark event) {
        Slot slot = slots[partition];
        synchronized (slot) {
            slot.noteEvent(map, event);
        }
    }

    /**
     * Whether a primary's decision of epoch {@code epoch} (an expiry, an eviction) applies to this
     * copy: it is a replica and knows no higher epoch.
     */
    public boolean acceptsFrom(int partition, long epoch) {
        if (refused(partition, epoch, "a decision")) {
            return false;
        }
        Slot slot = slots[partition];
        synchronized (slot) {
            boolean replica = slot.state == ReplicaState.SYNCING || slot.state == ReplicaState.ACTIVE;
            if (membership.inMaintenance() || !replica || epoch < slot.epoch) {
                return false;
            }
            slot.epoch = epoch;
            return true;
        }
    }

    /**
     * Called by a primary whose backup knows a higher epoch: syncs the partition again (pulling the
     * other copies, then taking a higher epoch), if this node is still its primary.
     */
    public void resync(int partition) {
        List<Member> sources;
        long round;
        Slot slot = slots[partition];
        synchronized (slot) {
            if (!isPrimary(partition) || slot.state != ReplicaState.ACTIVE) {
                return;
            }
            PartitionTable current = table;
            sources = others(current.replicas(partition));
            round = startSync(slot, sources);
        }
        scheduler.execute("partition-resync", () -> pull(partition, round, sources));
    }

    /**
     * Caller holds the lock; whether the copy changed. {@code reconcile}: {@code value} comes from
     * another copy (a pull, a hand-off), settled by the map's {@link Conflicts} rule if it has one;
     * else it is a primary's write, kept if it is the latest (or settled by that rule too when it
     * has the same version as this copy: a merged value repaired by the primary).
     */
    private boolean storeIfNewer(int partition, Slot slot, String map, byte[] key, Versioned value, boolean reconcile) {
        if (map.equals(Floors.MAP)) {
            if (!floors.raise(partition, key, value)) return false;
            slot.version++;
            return true;
        }
        if (floors.cover(partition, map, key, value)) return false;
        Versioned current = store.get(partition, map, key);
        if ((reconcile || sameVersion(current, value)) && conflicts.resolves(map)) {
            Versioned kept = conflicts.resolve(partition, map, key, current, value);
            if (kept == current) {
                return false;
            }
            store.put(partition, map, key, kept);
            slot.version++;
            return true;
        }
        if (current == null
                || value.supersedes(current)
                || (value.removed() && !current.removed() && !current.supersedes(value))) {
            store.put(partition, map, key, value);
            slot.version++;
            return true;
        }
        return false;
    }

    /**
     * Whether a primary leaves {@code other}, the copy of a backup, for its own expiry to settle: the entry
     * it holds is over, and the backup only noticed it first; or the backup still has an entry that is over
     * here and gone. Taking it would hide the end of the entry from the listeners, or tell it twice.
     */
    public static boolean expiresHere(Versioned mine, Versioned other, long now) {
        if (other == null) {
            return false;
        }
        if (mine == null) {
            return !other.removed() && other.expiry().ttlExpired(now);
        }
        return other.removed()
                && !mine.removed()
                && sameVersion(mine, other)
                && mine.expiry().ttlExpired(now);
    }

    /** Whether both are the same write: a primary's new write never is, a merged value sent as a repair may be. */
    private static boolean sameVersion(Versioned current, Versioned value) {
        return current != null
                && current.timestamp() == value.timestamp()
                && current.writer().equals(value.writer());
    }

    /**
     * Tells the services above that the copy of a partition this member serves changed outside
     * the changes it numbers (entries merged from another copy). Caller holds the partition lock.
     */
    public void rewritten(int partition) {
        if (serves(partition)) {
            handover.rewritten(partition);
        }
    }

    // --- membership events --------------------------------------------------------------------

    private volatile boolean frozen;
    private boolean placementPending;

    @Override
    public synchronized void policyChanged(io.fginc.legio.ClusterState state) {
        frozen = state != io.fginc.legio.ClusterState.ACTIVE;
        if (!frozen && placementPending) {
            placementPending = false;
            install(currentView, table);
        }
        recoverReturned();
    }

    @Override
    public synchronized void viewChanged(ClusterView previous, ClusterView view) {
        // On first join, pull from the owners that preceded us too.
        PartitionTable before = currentView.members().isEmpty()
                ? PartitionTable.of(previous.dataMembers(), slots.length, config.backupCount(), List.of(), topologies)
                : table;
        noteArrivals(currentView, view);
        currentView = view;
        settleUnsure();
        boolean opened = evaluateRestart();
        if (!config.baselineDelay().isZero()) {
            reservations.keySet().removeIf(view::contains);
            for (Member owner : previous.dataMembers()) {
                if (!view.contains(owner.uuid())) {
                    Reservation ticket = new Reservation(owner);
                    reservations.put(owner.uuid(), ticket);
                    scheduler.schedule(config.baselineDelay(), () -> expire(ticket));
                }
            }
        }
        if (frozen) {
            placementPending = true;
        } else {
            install(view, before);
        }
        copyTransfers.cancelDeparted();
        if (opened) {
            pullFromEveryMember();
        }
        recoverReturned();
    }

    /**
     * Takes the next step of this member's restart. Returns true when the persistent maps just
     * opened: every copy must then be pulled from every member ({@link #pullFromEveryMember}).
     * Caller holds this.
     */
    private boolean evaluateRestart() {
        return evaluateRestart(null);
    }

    private boolean evaluateRestart(MemberRecord confirmed) {
        Restart r = restart;
        if (r == null) {
            return false;
        }
        boolean wasOpen = r.open();
        if (r.evaluate(currentView, confirmed)) {
            publishRestartState();
        }
        return !wasOpen && r.open() && !currentView.members().isEmpty();
    }

    /**
     * When the persistent maps open after a restart of the whole cluster: each copy this member
     * holds pulls the copies of every data member, owner or not. A member that died before the
     * others may own copies that others updated while it was away, and hold in turn copies it no
     * longer owns; before the first read, each copy has merged them all. Caller holds this.
     */
    private void pullFromEveryMember() {
        pullFromEveryMember(p -> true);
    }

    private void pullFromEveryMember(IntPredicate wanted) {
        List<Member> sources = others(currentView.dataMembers());
        List<Runnable> syncs = new ArrayList<>();
        for (int p = 0; p < slots.length; p++) {
            int partition = p;
            Slot slot = slots[p];
            synchronized (slot) {
                if (wanted.test(p)
                        && table.isReplica(p, self.uuid())
                        && slot.state != null
                        && slot.state != ReplicaState.LEAVING) {
                    long round = startSync(slot, sources);
                    syncs.add(() -> pull(partition, round, sources));
                }
            }
        }
        if (!syncs.isEmpty()) {
            scheduler.execute("partition-sync", () -> syncs.forEach(Runnable::run));
        }
    }

    /**
     * Once a member came back with the copies of lost partitions: the copies here pull from every
     * member before these partitions are served again. Caller holds this.
     */
    private void recoverReturned() {
        Restart r = restart;
        if (r == null || frozen || currentView.members().isEmpty()) {
            return;
        }
        List<Loss> returned = r.returned();
        if (returned.isEmpty()) {
            return;
        }
        Set<Integer> partitions = new HashSet<>();
        returned.forEach(l -> partitions.addAll(l.partitions()));
        pullFromEveryMember(partitions::contains);
        r.end(returned);
        publishRestartState();
        LOG.log(
                System.Logger.Level.INFO,
                partitions.size() + " lost partition(s) of the persistent maps recovered: a member that held them"
                        + " came back");
    }

    private synchronized void restartPlaced() {
        Restart r = restart;
        if (r != null && !r.recovering() && r.placed(placedMembers, Map.copyOf(topologies)) > 0) {
            scheduler.schedule(Restart.DEAD_GRACE, this::restartPlaced);
        }
    }

    /** Data members of the installed table. Guarded by this. */
    private List<Member> placedMembers = List.of();

    private record Reservation(Member owner) {}

    private final Map<String, Reservation> reservations = new LinkedHashMap<>();
    /** Written under this; read without it by the transfers, to stop pulling from a member gone. */
    private volatile ClusterView currentView = ClusterView.EMPTY;

    private synchronized void expire(Reservation ticket) {
        String id = ticket.owner().uuid();
        if (reservations.get(id) == ticket) {
            reservations.remove(id);
            if (frozen) {
                placementPending = true;
            } else {
                install(currentView, table);
            }
        }
    }

    /**
     * Records the topology a member publishes. A change for a member placed in the current table
     * places the partitions again (at the next {@code ACTIVE} state when frozen).
     */
    @Override
    public synchronized void memberChanged(MemberRecord record) {
        Topology topology = TopologyAttribute.of(record).orElse(null);
        String uuid = record.uuid();
        Origin origin = new Origin(EntryAttribute.process(record), EntryAttribute.of(record));
        boolean news = !origin.equals(origins.put(uuid, origin));
        if (record.state() == MemberState.DEAD || record.state() == MemberState.LEFT) {
            departed.add(uuid);
        } else {
            departed.remove(uuid);
        }
        boolean placementChanged = false;
        PersistenceAttribute.State persistence =
                PersistenceAttribute.of(record.attributes()).orElse(null);
        boolean wasExcluding = serving.isEmpty();
        // install() checks our own Restart directly. Until publishRestartState runs, a policy change
        // (e.g. PASSIVE for a backup) may still publish Recovering after we started serving writes.
        boolean peerRecovering = !isSelf(record.member()) && persistence instanceof PersistenceAttribute.Recovering;
        if (peerRecovering ? recovering.add(uuid) : recovering.remove(uuid)) {
            placementChanged = true;
        }
        boolean nowServing = persistence instanceof PersistenceAttribute.Running r
                && r.serving()
                && record.state() != MemberState.DEAD
                && record.state() != MemberState.LEFT;
        if (nowServing ? serving.add(uuid) : serving.remove(uuid)) {
            placementChanged |= wasExcluding != serving.isEmpty() && !recovering.isEmpty();
        }
        Restart r = restart;
        boolean selfTurned = false;
        boolean opened = false;
        if (r != null) {
            r.recordChanged(record);
            boolean wasRecovering = r.recovering();
            opened = evaluateRestart();
            selfTurned = wasRecovering && !r.recovering();
        }
        if (!Objects.equals(topologies.get(uuid), topology)) {
            if (topology == null) {
                topologies.remove(uuid);
            } else {
                topologies.put(uuid, topology);
            }
            placementChanged = true;
        }
        boolean metOutsider = false;
        if (news && currentView.contains(uuid) && !isSelf(record.member())) {
            if (origin.entry().isPresent()) {
                unsure.add(uuid);
            }
            metOutsider = settleUnsure();
        }
        boolean placed = (placementChanged
                                && !record.member().lite()
                                && (currentView.contains(uuid) || reservations.containsKey(uuid))
                        || selfTurned
                        || metOutsider)
                && !currentView.members().isEmpty();
        if (placed) {
            if (frozen) {
                placementPending = true;
            } else {
                install(currentView, table);
            }
        }
        if (opened && !frozen) {
            pullFromEveryMember();
        }
        recoverReturned();
    }

    /**
     * Declared topology of the members, by uuid, as their records publish it; kept for a departed
     * member while it is in the view or reserved. Guarded by this.
     */
    private final Map<String, Topology> topologies = new HashMap<>();

    /**
     * Members that publish they are recovering their persistent maps: placed nowhere until they
     * run ({@link Restart}). Guarded by this.
     */
    private final Set<String> recovering = new HashSet<>();

    /**
     * Members that serve their persistent maps. While one does, the cluster runs: a member that
     * recovers is placed at once (it decides before it is, as it joins). Guarded by this.
     */
    private final Set<String> serving = new HashSet<>();

    /** Whether {@code uuid} is left out of the placement: it recovers in a cluster that restarts whole. */
    private boolean excluded(String uuid) {
        return currentView.maintenance().contains(uuid) || recovering.contains(uuid) && serving.isEmpty();
    }

    /**
     * Takes the next step of this member's restart that time allows (the wait for its baseline
     * ended); places it if it turned running.
     */
    public synchronized void restartTick() {
        restartTick(null);
    }

    @Override
    public synchronized void syncConfirmed(MemberRecord peer) {
        if (restart != null && restart.awaitsConfirmation()) {
            restartTick(peer);
        }
    }

    private void restartTick(MemberRecord confirmed) {
        Restart r = restart;
        if (r == null) {
            return;
        }
        boolean wasRecovering = r.recovering();
        boolean opened = evaluateRestart(confirmed);
        if (wasRecovering && !r.recovering() && !currentView.members().isEmpty()) {
            if (frozen) {
                placementPending = true;
            } else {
                install(currentView, table);
            }
        }
        if (opened && !frozen) {
            pullFromEveryMember();
        }
        recoverReturned();
    }

    private final Object publishing = new Object();

    /** Publishes, outside the membership's lock, where this member's restart is. */
    private void publishRestartState() {
        scheduler.execute("persistence-state", () -> {
            Restart r = restart;
            synchronized (publishing) { // the last state read is the last one published
                membership.setPersistenceAttribute(PersistenceAttribute.KEY, PersistenceAttribute.encode(r.state()));
            }
        });
    }

    /** Every member this node had in a view, to tell a member that comes back from a new one. Guarded by this. */
    private final Set<String> seen = new HashSet<>();

    /** A member's process, and the one it entered its cluster through, empty while it joins. */
    private record Origin(String process, Optional<String> entry) {}

    /** By uuid, as the latest records tell; forgotten with {@link #topologies}. Guarded by this. */
    private final Map<String, Origin> origins = new HashMap<>();

    /** Every process this node had in a view. Guarded by this. */
    private final Set<String> met = new HashSet<>();

    /**
     * Members that were in service apart from this node, whose copies are not pulled yet: from a cluster
     * that formed on its own, back from a network cut, or restarted alone. Their copies may hold entries
     * that this side lacks. Guarded by this.
     */
    private final Set<String> outsiders = new HashSet<>();

    /**
     * The outsiders pulled lately, by uuid, with when they stop counting as such ({@link Clock#nanos}). Until
     * then the rest of their side may be unknown here, and their copies may be on their way to the
     * owners: a member that entered through one is an outsider too, and a new owner pulls from them as
     * well. Guarded by this.
     */
    private final Map<String, Long> settling = new HashMap<>();

    /**
     * Members of the view that have just told how they entered their cluster, as they came into it or, if
     * it counted them already, later: they restarted sooner than their death was declared, or the answer to
     * their join was lost. {@link #settleUnsure} tells whether they served apart. Guarded by this.
     */
    private final Set<String> unsure = new HashSet<>();

    /**
     * Notes the members that come into the view: a process met before is back from a network cut, hence an
     * {@link #outsiders outsider}; the others are {@link #unsure}, unless they are still joining, empty.
     * Before this node's own first view it holds nothing, and pulls everything anyway. Caller holds this.
     */
    private void noteArrivals(ClusterView before, ClusterView view) {
        outsiders.removeIf(uuid -> !view.contains(uuid));
        settling.keySet().removeIf(uuid -> !view.contains(uuid));
        if (!before.members().isEmpty()) {
            before.members().forEach(m -> processOf(m).ifPresent(met::add));
            for (Member m : view.members()) {
                Origin origin = origins.get(m.uuid());
                if (!before.contains(m.uuid())
                        && origin != null
                        && origin.entry().isPresent()) {
                    (met.contains(origin.process()) ? outsiders : unsure).add(m.uuid());
                }
            }
        }
        view.members().forEach(m -> processOf(m).ifPresent(met::add));
    }

    /**
     * Tells the {@link #outsiders} among the {@link #unsure} from those that joined this side, empty:
     * these entered through a member of it, or through one that did. One that names a process whose own
     * news is still to come waits for it, as in a rolling restart. Whether it found an outsider. Caller
     * holds this.
     */
    private boolean settleUnsure() {
        // This node joined the member it entered through, whoever that one entered through itself.
        Origin own = origins.get(self.uuid());
        String joined = own == null ? "" : own.entry().orElse("");
        unsure.removeIf(uuid -> !currentView.contains(uuid)
                || origins.get(uuid).entry().isEmpty()
                || origins.get(uuid).process().equals(joined));
        if (unsure.isEmpty()) {
            return false;
        }
        Set<String> ours = ours();
        unsure.removeAll(enteredThrough(ours::contains));
        Set<String> waiting = enteredThrough(this::newsToCome);
        boolean found = outsiders.addAll(
                unsure.stream().filter(uuid -> !waiting.contains(uuid)).toList());
        unsure.retainAll(waiting);
        return found;
    }

    /** The {@link #unsure} that entered through a process {@code which} holds for, or through one that did. */
    private Set<String> enteredThrough(Predicate<String> which) {
        Set<String> through = new HashSet<>();
        Set<String> processes = new HashSet<>();
        boolean found = true;
        while (found) {
            found = false;
            for (String uuid : unsure) {
                Origin origin = origins.get(uuid);
                String entry = origin.entry().orElseThrow();
                if (!through.contains(uuid) && (processes.contains(entry) || which.test(entry))) {
                    through.add(uuid);
                    processes.add(origin.process());
                    found = true;
                }
            }
        }
        return through;
    }

    /** Whether {@code process} is a later one of a member of the view than this node knows, or still joins. */
    private boolean newsToCome(String process) {
        return currentView.members().stream()
                .map(m -> origins.get(m.uuid()))
                .filter(Objects::nonNull)
                .anyMatch(known -> EntryAttribute.restarted(known.process(), process)
                        || known.process().equals(process) && known.entry().isEmpty());
    }

    /**
     * The processes of this node's side: those of its view, and the earlier ones it knew of them, but for
     * the outsiders, even pulled lately, and the members still {@link #unsure} or joining.
     */
    private Set<String> ours() {
        long now = clock.nanos();
        settling.values().removeIf(until -> now - until >= 0);
        Set<String> ours = new HashSet<>();
        for (Member m : currentView.members()) {
            Origin origin = origins.get(m.uuid());
            if (origin == null || outsiders.contains(m.uuid()) || settling.containsKey(m.uuid())) {
                continue;
            }
            met.stream()
                    .filter(earlier -> EntryAttribute.restarted(earlier, origin.process()))
                    .forEach(ours::add);
            if (!unsure.contains(m.uuid()) && origin.entry().isPresent()) {
                ours.add(origin.process());
            }
        }
        return ours;
    }

    private Optional<String> processOf(Member m) {
        return Optional.ofNullable(origins.get(m.uuid())).map(Origin::process);
    }

    /** Members whose latest record is dead or left. Guarded by this. */
    private final Set<String> departed = new HashSet<>();

    /** {@code members} without those still recovering their persistent maps. */
    private synchronized List<Member> placeable(List<Member> members) {
        return members.stream().filter(m -> !excluded(m.uuid())).toList();
    }

    private synchronized Map<String, Topology> topologies() {
        return Map.copyOf(topologies);
    }

    /** Receive budgets for new replicas. Only the preview also counts ordinary map bytes and promotions. */
    public Map<String, Destination> incoming(
            PartitionTable next, java.util.function.Predicate<String> blockMap, boolean preview) {
        Map<String, Destination> result = new HashMap<>();
        PartitionTable before = table;
        for (int p = 0; p < slots.length; p++) {
            if (!before.isReplica(p, self.uuid())) continue;
            long live = 0;
            long blocks = 0;
            long nativeBytes = 0;
            synchronized (slots[p]) {
                for (String map : store.maps(p)) {
                    boolean block = blockMap.test(map);
                    if (block || preview) {
                        long bytes = store.liveBytes(p, map);
                        live += bytes;
                        if (block) blocks += bytes;
                    }
                    if (config.offHeap(map)) nativeBytes += store.estimatedBytes(p, map);
                }
            }
            for (Member dest : next.replicas(p)) {
                boolean add = !before.isReplica(p, dest.uuid());
                boolean primary = preview && self.equals(before.primary(p)) && dest.equals(next.primary(p));
                if (!add && !primary) continue;
                result.merge(
                        dest.uuid(),
                        new Destination(
                                dest,
                                add ? 1 : 0,
                                primary ? 1 : 0,
                                add ? live : 0,
                                add ? blocks : 0,
                                add ? nativeBytes : 0),
                        (a, b) -> new Destination(
                                dest,
                                a.copies() + b.copies(),
                                a.primaries() + b.primaries(),
                                a.liveBytes() + b.liveBytes(),
                                a.blockBytes() + b.blockBytes(),
                                a.nativeBytes() + b.nativeBytes()));
            }
        }
        return result;
    }

    /** Use exactly the placement inputs of install, without touching any replica state. */
    public synchronized PartitionTable without(String uuid) {
        return PartitionTable.of(
                currentView.without(uuid).dataMembers(), slots.length, config.backupCount(), List.of(), topologies);
    }

    private void install(ClusterView view, PartitionTable before) {
        List<Member> ranked = new ArrayList<>(view.members());
        reservations.values().forEach(r -> ranked.add(r.owner()));
        ranked.removeIf(m -> excluded(m.uuid()));
        Restart restarting = restart;
        boolean selfRecovering = restarting != null && restarting.recovering();
        if (selfRecovering) {
            ranked.removeIf(m -> m.uuid().equals(self.uuid()));
        }
        departed.removeIf(uuid -> {
            boolean forgotten = !view.contains(uuid) && !reservations.containsKey(uuid);
            if (forgotten) {
                topologies.remove(uuid);
                origins.remove(uuid);
            }
            return forgotten;
        });
        PartitionTable next = PartitionTable.of(
                ranked, slots.length, config.backupCount(), List.copyOf(reservations.keySet()), topologies);
        reportPlacement(before.placement(), next.placement());
        if (selfRecovering) {
            // Its recovered copies stay as they are until it runs: placed nowhere, nothing to send.
            table = next;
            return;
        }
        placedMembers = ranked.stream()
                .filter(m -> !m.lite() && !reservations.containsKey(m.uuid()))
                .toList();
        if (restarting != null) {
            long recheck = restarting.placed(placedMembers, Map.copyOf(topologies));
            if (recheck > 0) {
                scheduler.schedule(Restart.DEAD_GRACE, this::restartPlaced);
            }
        }
        List<Runnable> syncs = new ArrayList<>();
        Set<String> placedBefore = new HashSet<>();
        for (int p = 0; p < slots.length; p++) {
            for (Member m : before.replicas(p)) {
                placedBefore.add(m.uuid());
            }
        }
        Set<String> seenBefore = Set.copyOf(seen);
        view.members().forEach(m -> seen.add(m.uuid()));
        // Any member of another side may hold entries of any partition: it keeps the copies it no longer owns
        // until their owners have them, so every copy here pulls from all of them.
        List<Member> arrived = others(placedMembers).stream()
                .filter(m -> outsiders.contains(m.uuid()))
                .toList();
        List<Member> apart = others(placedMembers).stream()
                .filter(m -> outsiders.contains(m.uuid()) || settling.containsKey(m.uuid()))
                .toList();
        long settled = settledAt();
        boolean leaving = false;
        for (int p = 0; p < slots.length; p++) {
            int partition = p;
            List<Member> oldReplicas = before.replicas(p);
            List<Member> newReplicas = next.replicas(p);
            boolean replica = next.isReplica(p, self.uuid());
            boolean replicasChanged = !uuids(oldReplicas).equals(uuids(newReplicas));
            Slot slot = slots[p];
            synchronized (slot) {
                if (replica) {
                    if (apart.contains(next.primary(p))) slot.recheckUntil = settled;
                    boolean joins = slot.state == null || slot.state == ReplicaState.LEAVING;
                    boolean primaryOfChangedSet = replicasChanged && isSelf(next.primary(p));
                    boolean syncingSetChanged = replicasChanged && slot.state == ReplicaState.SYNCING;
                    // A primary that stays primary with its copy active served every write the
                    // other copies hold. It needs only those of a member it did not place before
                    // but knew (back from a split, with the writes of the other side) or that comes
                    // from another cluster; any other member joins empty. With persistent maps any
                    // member may come back with its maps, seen or not by this process: every new
                    // one is pulled.
                    // Only when every copy that leaves the set is still a member (a member joined
                    // and took its place): when one is gone from the view (dead, left, cut off),
                    // the old sync runs, whose claim the backups confirm before the primary serves.
                    boolean stays = primaryOfChangedSet
                            && !joins
                            && slot.state == ReplicaState.ACTIVE
                            && isSelf(oldReplicas.isEmpty() ? null : oldReplicas.getFirst())
                            && oldReplicas.stream().allMatch(m -> view.contains(m.uuid()));
                    List<Member> newcomers = others(newReplicas).stream()
                            .filter(m -> !placedBefore.contains(m.uuid())
                                    && (restarting != null || seenBefore.contains(m.uuid())))
                            .toList();
                    if (stays && newcomers.isEmpty() && arrived.isEmpty()) {
                        Claim claim = claimStaying(slot, partition);
                        List<Member> backups = others(newReplicas);
                        syncs.add(() -> backups.forEach(b -> messenger.send(b.address(), claim)));
                    } else if (joins || primaryOfChangedSet || syncingSetChanged) {
                        List<Member> sources = stays
                                ? union(newcomers, arrived, view)
                                : union(others(union(oldReplicas, newReplicas, view)), apart, view);
                        if (restarting != null && slot.state == ReplicaState.SYNCING) {
                            // A member that is no replica may hold recovered copies the round still waits for.
                            sources = union(slot.sources, sources, view);
                        }
                        List<Member> asked = sources;
                        long round = startSync(slot, asked);
                        syncs.add(() -> pull(partition, round, asked));
                    } else if (!arrived.isEmpty()) {
                        // A copy of one side is served, or counts as one, only with the entries of the other.
                        List<Member> asked =
                                slot.state == ReplicaState.SYNCING ? union(slot.sources, arrived, view) : arrived;
                        boolean again = slot.pullAgain;
                        long round = startSync(slot, asked);
                        slot.pullAgain = again;
                        syncs.add(() -> pull(partition, round, asked));
                    }
                } else if (store.isEmpty(p)) {
                    Runnable notice = epochNotice(p, slot, next);
                    if (notice != null) {
                        syncs.add(notice);
                    }
                    drop(p, slot); // nothing to hand over
                } else {
                    if (slot.state != ReplicaState.LEAVING) {
                        slot.state = ReplicaState.LEAVING;
                        slot.delivered.clear();
                        slot.ready.complete(null);
                    }
                    leaving = true;
                }
            }
        }
        // Published once every copy has its new state: a member that becomes primary is SYNCING by
        // then, so it serves no write before it claimed its epoch (writes of the unclaimed epoch would
        // escape the fencing of the backups and the numbering of the events).
        table = next;
        ranked.stream().filter(m -> outsiders.remove(m.uuid())).forEach(m -> settling.put(m.uuid(), settled));
        if (!syncs.isEmpty()) {
            scheduler.execute("partition-sync", () -> syncs.forEach(Runnable::run));
        }
        if (leaving) {
            scheduler.execute("partition-handoff", this::handOff);
        }
    }

    /** Logs when the topology stops protecting every partition, and when it does again. */
    private void reportPlacement(PlacementInfo before, PlacementInfo now) {
        if (!now.undeclared().isEmpty() && !now.undeclared().equals(before.undeclared())) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "Placement ignores the topology: " + now.undeclared().size() + " data member(s) declare"
                            + " none (" + now.undeclared() + "); set LEGIO_ZONE / LEGIO_HOST on every member");
        } else if (now.degradedPartitions() > 0 && before.degradedPartitions() == 0) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "Placement degraded: " + now.degradedPartitions() + " partition(s) have two copies on"
                            + " one host, rack or zone (" + now.zones() + " zone(s), " + now.hosts()
                            + " host(s) for " + (config.backupCount() + 1) + " copies)");
        } else if (now.topologyAware() && !now.degraded() && before.degraded()) {
            LOG.log(
                    System.Logger.Level.INFO,
                    () -> "Placement follows the topology again: copies on distinct hosts and zones (" + now.zones()
                            + " zone(s), " + now.hosts() + " host(s))");
        }
    }

    /** What the restarted member acknowledged before was held by its earlier process: it no longer counts. */
    @Override
    public void memberRestarted(Member member) {
        for (Slot slot : slots) {
            synchronized (slot) {
                slot.delivered.remove(member.uuid());
            }
        }
    }

    /**
     * Before a graceful leave: sends every copy held here to its owners among {@code remaining}, and
     * waits for their answers, at most a call timeout. A lite member holds nothing and sends nothing.
     */
    @Override
    public void leaving(List<Member> remaining) {
        if (self.lite()) {
            return;
        }
        if (remaining.stream().allMatch(Member::lite)) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    config.persistence()
                            ? "No data member remains in the cluster: the maps of this node that are not"
                                    + " persistent are lost, the persistent ones stay on its disk"
                            : "No data member remains in the cluster: the data of this node is lost");
            return;
        }
        // From now on this node takes no write and no copy: the snapshots below are its last word.
        departing = true;
        for (Slot slot : slots) {
            synchronized (slot) {
                slot.ready.complete(null); // an operation that waits for a sync goes to the next owner
            }
        }
        // The copies this node was still taking are of no use now: their turns go to those it hands over.
        copyTransfers.cancelUnwanted();
        // Frozen: no new owner, but the replicas of the installed table still receive the copy.
        PartitionTable after = !frozen && (config.baselineDelay().isZero() || config.backupCount() == 0)
                ? PartitionTable.of(placeable(remaining), slots.length, config.backupCount(), List.of(), topologies())
                : table;
        int unsent = 0;
        Map<Integer, List<CompletableFuture<Boolean>>> sent = new LinkedHashMap<>();
        for (int p = 0; p < slots.length; p++) {
            int partition = p;
            boolean holds = withLock(p, () -> slots[partition].state != null && !store.isEmpty(partition));
            if (!holds) {
                continue;
            }
            // Taken when its turn comes, a few partitions at a time; only what an owner lacks travels.
            // Event marks before the versions: the copy holds at least every write they count.
            Supplier<CopyTransfers.Outgoing> copy = () -> {
                Slot slot = slots[partition];
                long epoch = withLock(partition, () -> slot.epoch);
                Map<String, EventMark> marks = withLock(partition, () -> Map.copyOf(slot.eventMarks));
                var receipts = handover.export(partition); // before the versions, as the marks
                return new CopyTransfers.Outgoing(
                        epoch, new Transfers.Snapshot(versions(partition), loader(partition), marks, receipts));
            };
            for (Member m : after.replicas(p)) {
                if (isSelf(m)) continue;
                sent.computeIfAbsent(p, k -> new ArrayList<>()).add(copyTransfers.push(m, partition, copy));
            }
            if (!sent.containsKey(p)) {
                unsent++;
            }
        }
        if (unsent > 0 && frozen) {
            int kept = unsent;
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> kept + " partition(s) have no other replica while the cluster is frozen: their copies"
                            + " on this node leave with it");
        }
        // One owner that keeps the copy is enough: the others get it from it. A refusal from a member
        // that died meanwhile (not yet declared dead) is expected and only logged at DEBUG.
        int lost = 0;
        for (Map.Entry<Integer, List<CompletableFuture<Boolean>>> e : sent.entrySet()) {
            boolean kept = false;
            for (CompletableFuture<Boolean> f : e.getValue()) {
                try {
                    kept |= Boolean.TRUE.equals(scheduler.await(f));
                } catch (ExecutionException failed) {
                    int partition = e.getKey();
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "A hand-off of partition " + partition + " failed: "
                                    + (failed.getCause() == null
                                            ? "unknown"
                                            : failed.getCause().getClass().getSimpleName()));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            if (!kept) {
                lost++;
            }
        }
        if (lost > 0) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    lost + " partition(s) handed to no remaining member before leaving: their copies on"
                            + " this node are gone, other copies may remain");
        }
    }

    // --- syncing ------------------------------------------------------------------------------

    /** Caller holds the lock. Turns the copy {@code SYNCING} under a new round; returns the round. */
    private long startSync(Slot slot, List<Member> sources) {
        if (slot.state != ReplicaState.SYNCING) {
            slot.ready = new CompletableFuture<>();
        }
        slot.state = ReplicaState.SYNCING;
        slot.pullAgain = false;
        slot.delivered.clear();
        slot.handing = false;
        slot.sources = sources;
        slot.round = rounds.incrementAndGet();
        return slot.round;
    }

    /**
     * Pulls the copy of each source in turn, chunk by chunk ({@link CopyTransfers}), sending each the
     * Merkle leaves of this copy as it is by then: what an earlier source gave is not sent again.
     * The round finishes once every source gave its whole copy, or left the view; until then the
     * copy stays {@code SYNCING}. A source that fails is asked again after a wait that doubles up
     * to {@link #MAX_REPULL_WAIT}. Entries the store refuses (full) do not hold the round back: the
     * copy turns {@code ACTIVE} without them, lacks them ({@link #lacks(int, String, byte[])}) and
     * pulls them again in later passes, as long as the round lasts. A newer round abandons this one.
     */
    private void pull(int partition, long round, List<Member> sources) {
        pullFrom(partition, round, sources, 0, 0, 0);
    }

    /** Longest wait before a source is asked again, or a copy lacking entries pulls them again. */
    private static final Duration MAX_REPULL_WAIT = Duration.ofSeconds(30);

    private static Duration repullWait(int attempt) {
        Duration wait = Duration.ofSeconds(1L << Math.min(attempt, 5));
        return wait.compareTo(MAX_REPULL_WAIT) > 0 ? MAX_REPULL_WAIT : wait;
    }

    private void pullFrom(int partition, long round, List<Member> sources, int next, int attempt, int pass) {
        if (!filling(partition, round)) {
            return;
        }
        if (next == sources.size()) {
            endPass(partition, round, sources, pass);
            return;
        }
        Member source = sources.get(next);
        copyTransfers
                .pull(source, partition, ownLeaves(partition), new CopyTransfers.Target() {
                    @Override
                    public boolean wanted() {
                        return filling(partition, round) && currentView.contains(source.uuid());
                    }

                    @Override
                    public long epoch() {
                        return PartitionService.this.epoch(partition);
                    }

                    @Override
                    public boolean forPrimary() {
                        return isPrimary(partition);
                    }

                    @Override
                    public void merge(Copy chunk) {
                        PartitionService.this.merge(partition, chunk);
                    }
                })
                .whenComplete((complete, error) -> {
                    if (error != null) {
                        Duration again = repullWait(attempt);
                        LOG.log(
                                System.Logger.Level.WARNING,
                                "The copy of partition " + partition + " from " + source + " failed (" + error
                                        + "): asked again in " + again.toSeconds() + " s");
                        scheduler.schedule(
                                again,
                                () -> scheduler.execute(
                                        "partition-sync",
                                        () -> pullFrom(partition, round, sources, next, attempt + 1, pass)));
                        return;
                    }
                    scheduler.execute("partition-sync", () -> pullFrom(partition, round, sources, next + 1, 0, pass));
                });
    }

    /**
     * Every source gave its copy: a syncing copy finishes its round, and one that lacks entries its
     * store refused pulls them again later, from the sources still in the view and the replicas.
     * What it lacked and no source offered again is held by none of them: no longer waited for.
     */
    private void endPass(int partition, long round, List<Member> sources, int pass) {
        Slot slot = slots[partition];
        int lost;
        int lacking;
        boolean syncing;
        synchronized (slot) {
            if (slot.round != round) {
                return;
            }
            lost = slot.endPass();
            lacking = slot.missing.values().stream().mapToInt(Set::size).sum();
            syncing = slot.state == ReplicaState.SYNCING;
        }
        if (lost > 0) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    lost + " entr(ies) of partition " + partition + " this node could not store are held by"
                            + " none of its sources any more: no longer waited for");
        }
        if (syncing) {
            finishSync(partition, round);
        }
        if (lacking == 0) {
            if (pass > 0) {
                LOG.log(System.Logger.Level.INFO, "The copy of partition " + partition + " is whole again");
            }
            return;
        }
        Duration again = repullWait(pass);
        LOG.log(
                pass == 0 ? System.Logger.Level.WARNING : System.Logger.Level.DEBUG,
                () -> "The copy of partition " + partition + " lacks " + lacking + " entr(ies) its store could not"
                        + " hold (store full): it does not count as a copy, serves its other keys, and pulls them"
                        + " again in " + again.toSeconds() + " s");
        scheduler.schedule(
                again,
                () -> scheduler.execute(
                        "partition-sync",
                        () -> pullFrom(partition, round, refillSources(partition, sources), 0, 0, pass + 1)));
    }

    /** Where a copy lacking entries pulls them again: the earlier sources still in the view, then the replicas. */
    private List<Member> refillSources(int partition, List<Member> sources) {
        Map<String, Member> by = new LinkedHashMap<>();
        for (Member m : sources) {
            if (currentView.contains(m.uuid())) by.putIfAbsent(m.uuid(), m);
        }
        for (Member m : others(table.replicas(partition))) {
            by.putIfAbsent(m.uuid(), m);
        }
        return List.copyOf(by.values());
    }

    /**
     * Whether the copy is still filled in {@code round}: syncing, or active and lacking entries.
     * Never once this node is {@link #departing()}.
     */
    private boolean filling(int partition, long round) {
        if (departing) {
            return false;
        }
        Slot slot = slots[partition];
        synchronized (slot) {
            return slot.round == round
                    && (slot.state == ReplicaState.SYNCING || slot.state == ReplicaState.ACTIVE && slot.lacks());
        }
    }

    /** The Merkle leaves of this node's copy of the partition: empty when it holds nothing. */
    private byte[] ownLeaves(int partition) {
        return Transfers.leaves(versions(partition));
    }

    /** Entries whose value is hashed under one hold of the lock, when the store keeps no digest. */
    private static final int HASHED_PER_LOCK = 256;

    /**
     * The versions of this node's copy of a partition, none when it holds no copy: each a removal
     * or with the SHA-256 of its value, for Merkle leaves. Reads no value when the store keeps the
     * digests (blocks on disk); otherwise reads and hashes the values a few at a time, never all at
     * once. An entry gone meanwhile is left out.
     */
    private List<EntryVersion> versions(int partition) {
        List<EntryVersion> raw = withLock(partition, () -> {
            if (slots[partition].state == null) {
                return new ArrayList<EntryVersion>();
            }
            List<EntryVersion> all = new ArrayList<>();
            store.forEachVersion(partition, all::add);
            return all;
        });
        raw.sort(Floors.FIRST);
        List<EntryVersion> versions = new ArrayList<>(raw.size());
        MessageDigest sha256 = sha256();
        for (int from = 0; from < raw.size(); from += HASHED_PER_LOCK) {
            List<EntryVersion> part = raw.subList(from, Math.min(raw.size(), from + HASHED_PER_LOCK));
            withLock(partition, () -> {
                for (EntryVersion v : part) {
                    if (v.removed() || v.digest() != null) {
                        versions.add(v);
                        continue;
                    }
                    Versioned now = store.get(partition, v.map(), v.key());
                    if (now != null) {
                        versions.add(new EntryVersion(
                                v.map(),
                                v.key(),
                                now.timestamp(),
                                now.writer(),
                                now.expiry(),
                                now.removed(),
                                now.removed() ? 0 : now.value().length,
                                now.removed() ? null : sha256.digest(now.value())));
                    }
                }
            });
        }
        return versions;
    }

    /** Reads the current entries of a partition of this node, under its lock: for a chunk. */
    private Transfers.Loader loader(int partition) {
        return part -> withLock(partition, () -> {
            List<StoredEntry> entries = new ArrayList<>(part.size());
            for (EntryVersion v : part) {
                Versioned now = store.get(partition, v.map(), v.key());
                entries.add(now == null ? null : new StoredEntry(v.map(), v.key(), now));
            }
            return entries;
        });
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Merges a copy into this node's own, if it holds one; keeps the highest epoch. An entry the
     * store refuses (full or failing) is lacking from then on; in a map with a maximum size it is
     * dropped instead, as an eviction would, with the older version this copy held.
     */
    private void merge(int partition, Copy chunk) {
        long epoch = chunk.epoch();
        if (refused(partition, epoch, "a copy")) {
            return;
        }
        Handover.AfterMerge after = handover.adopt(partition, chunk.handover());
        Slot slot = slots[partition];
        synchronized (slot) {
            // This chunk may have been requested before the drain. Fail the pull so a
            // rejected preflight retries it instead of marking an incomplete copy ACTIVE.
            if (membership.inMaintenance()) throw new IllegalStateException("Member in maintenance");
            if (slot.state == null) {
                return; // dropped meanwhile: the sender still holds what it sent
            }
            slot.epoch = Math.max(slot.epoch, epoch);
            chunk.eventMarks().forEach(slot::noteEvent);
            int[] refused = {0};
            boolean[] changed = {false};
            store.inBatch(partition, () -> {
                for (StoredEntry e : chunk.entries()) {
                    try {
                        changed[0] |= storeIfNewer(partition, slot, e.map(), e.key(), e.value(), true);
                        slot.know(e.map(), e.key());
                    } catch (UncheckedIOException | StoreFullException full) {
                        refused[0]++;
                        if (config.mapConfig(e.map()).maxSize() > 0) {
                            store.remove(partition, e.map(), e.key());
                            changed[0] = true;
                        } else {
                            slot.refuse(e.map(), e.key());
                        }
                    }
                }
            });
            after.merged(chunk.last() && refused[0] == 0 && !slot.lacks());
            if (changed[0]) {
                rewritten(partition);
            }
            overtakeLaterEpoch(partition, slot);
            if (refused[0] > 0) {
                int n = refused[0];
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> n + " entr(ies) of partition " + partition
                                + " could not be stored here (store full or failing)");
            }
        }
    }

    /**
     * Ends a sync round: a backup's copy turns {@code ACTIVE}; a primary takes a new epoch, tells the
     * other replicas ({@link Claim}), and turns {@code ACTIVE} once each answered or timed out.
     */
    private void finishSync(int partition, long round) {
        Slot slot = slots[partition];
        Claim claim;
        List<Member> backups;
        synchronized (slot) {
            if (slot.round != round || slot.state != ReplicaState.SYNCING) {
                return;
            }
            Member primary = table.primary(partition);
            if (!isSelf(primary)) {
                if (slot.pullAgain && primary != null) {
                    pullPrimary(partition, slot, primary);
                } else {
                    activate(slot);
                }
                return;
            }
            slot.epoch = Math.addExact(slot.epoch, 1);
            slot.eventPriors = Map.copyOf(slot.eventMarks);
            slot.eventEpoch = slot.epoch;
            slot.eventSeqs.clear();
            claim = new Claim(partition, slot.epoch);
            backups = others(table.replicas(partition));
            if (backups.isEmpty()) {
                activateClaimed(partition, slot);
                return;
            }
        }
        AtomicInteger pending = new AtomicInteger(backups.size());
        for (Member backup : backups) {
            messenger.request(backup.address(), claim, pullTimeout()).whenComplete((response, error) -> {
                if (pending.decrementAndGet() == 0) {
                    synchronized (slot) {
                        if (slot.round == round && slot.state == ReplicaState.SYNCING) {
                            activateClaimed(partition, slot);
                        }
                    }
                }
            });
        }
    }

    /** The primary serves the epoch it claimed; caller holds the lock. */
    private void activateClaimed(int partition, Slot slot) {
        activate(slot);
        handover.rewritten(partition);
    }

    /** Caller holds the lock. */
    private static void activate(Slot slot) {
        slot.state = ReplicaState.ACTIVE;
        slot.ready.complete(null);
    }

    /**
     * Caller holds the lock. A primary that keeps its place and its active copy while its set of
     * replicas changes claims a new epoch as a sync would end, without leaving {@code ACTIVE}: its
     * writes carry the new epoch at once (a backup accepts a higher epoch), its events are numbered
     * in it, and the services above learn of the claim ({@link Handover#rewritten}). Returns the
     * claim to tell the backups, so that a later primary takes a higher epoch still.
     */
    private Claim claimStaying(Slot slot, int partition) {
        slot.epoch = Math.addExact(slot.epoch, 1);
        slot.eventPriors = Map.copyOf(slot.eventMarks);
        slot.eventEpoch = slot.epoch;
        slot.eventSeqs.clear();
        handover.rewritten(partition);
        return new Claim(partition, slot.epoch);
    }

    /**
     * Caller holds the lock. A copy from another member (merged, handed off, or the epoch of a pull)
     * told this active primary of an epoch above the one it numbers its events in: that member
     * served the partition meanwhile, as each side of a network split claims its own epochs. The
     * primary claims a higher epoch still, so that its events and answers come after everything the
     * other side gave out; a subscriber that followed the other side would otherwise take them for
     * those of an earlier primary, for good. The claim reaches the backups once the lock is released.
     */
    private void overtakeLaterEpoch(int partition, Slot slot) {
        if (slot.state != ReplicaState.ACTIVE || slot.epoch <= slot.eventEpoch || !isPrimary(partition)) {
            return;
        }
        Claim claim = claimStaying(slot, partition);
        List<Member> backups = others(table.replicas(partition));
        if (!backups.isEmpty()) {
            scheduler.execute("partition-claim", () -> backups.forEach(b -> messenger.send(b.address(), claim)));
        }
    }

    /**
     * Caller holds the lock. This active copy was left out of an epoch: the others declared this node dead
     * (paused longer than the suspicion timeout, or cut off) and served without it, while it may have lost
     * none of them from its view. A primary takes the copies of every member before it serves on, as any may
     * have owned the partition meanwhile; a backup takes that of its primary.
     */
    private void catchUp(int partition, Slot slot) {
        Member primary = table.primary(partition);
        if (primary == null || departing) {
            return;
        }
        if (!isSelf(primary)) {
            slot.recheckUntil = settledAt();
            pullPrimary(partition, slot, primary);
            return;
        }
        List<Member> sources = others(currentView.dataMembers());
        long round = startSync(slot, sources);
        scheduler.execute("partition-resync", () -> pull(partition, round, sources));
    }

    /** When a meeting of two sides that starts now is over: the news of every member has spread by then. */
    private long settledAt() {
        return clock.nanos() + config.suspicionTimeout().multipliedBy(2).toNanos();
    }

    private Message handleClaim(Claim claim) {
        if (refused(claim.partition(), claim.epoch(), "a claim")) {
            return new Failure("Claim refused: partition or epoch out of bounds");
        }
        Slot slot = slots[claim.partition()];
        synchronized (slot) {
            // Each claim is one above the last: a copy that missed one missed the writes of that epoch too.
            boolean leftOut = slot.state == ReplicaState.ACTIVE && claim.epoch() > slot.epoch + 1;
            slot.epoch = Math.max(slot.epoch, claim.epoch());
            Member primary = table.primary(claim.partition());
            if (primary != null && !isSelf(primary) && (leftOut || clock.nanos() - slot.recheckUntil < 0)) {
                if (slot.state == ReplicaState.SYNCING) {
                    slot.pullAgain = true;
                } else if (slot.state == ReplicaState.ACTIVE) {
                    pullPrimary(claim.partition(), slot, primary);
                }
            }
        }
        return new Ack();
    }

    /**
     * Whether a peer's {@code partition} or {@code epoch} is out of bounds: no such partition, or an
     * epoch above {@link #MAX_EPOCH}, which only a faulty or forged peer sends; logged.
     */
    private boolean refused(int partition, long epoch, String what) {
        if (partition >= 0 && partition < slots.length && epoch >= 0 && epoch <= MAX_EPOCH) {
            return false;
        }
        LOG.log(
                System.Logger.Level.WARNING,
                "Refused {0} of partition {1} at epoch {2}: out of bounds",
                what,
                partition,
                epoch);
        return true;
    }

    /**
     * Gives a chunk of this node's copy of a partition ({@link Transfers}): chunk 0 takes the copy,
     * keeps only the ranges that differ from the asker's leaves, and opens the transfer. Refused
     * while this member recovers its persistent maps: what it recovered may be discarded once it
     * decides, and must not reach another copy before. Refused too until these entries are placed.
     */
    private Message handlePull(Pull pull) {
        int p = pull.partition();
        if (refused(p, pull.epoch(), "a pull")) {
            return new Failure("Pull refused: partition or epoch out of bounds");
        }
        if (recovering()) {
            return new Failure("recovering its persistent maps: no copy of partition " + p + " to give yet");
        }
        Slot slot = slots[p];
        boolean complete = true;
        if (pull.seq() == 0) {
            if (transfers.full()) {
                return new Failure("gives " + Transfers.MAX_SERVED + " copies already: ask partition " + p + " later");
            }
            Map<String, EventMark> marks; // before the versions: the copy holds every write they count
            synchronized (slot) {
                // Entries recovered from the disk count as a copy only once the first placement is
                // installed. An empty answer meanwhile would pass for a complete copy.
                if (slot.state == null && !store.isEmpty(p)) {
                    return new Failure("Partition " + p + " not placed here yet: ask again after the view changes");
                }
                // The new primary can see the join before we do. A snapshot taken now could
                // miss a final write here: a primary demoted to backup keeps its copy, without
                // handing it off. Let the pull retry once our table has changed.
                if (pull.forPrimary() && isPrimary(p) && !departing) {
                    return new Failure("Still primary of partition " + p + ": ask again after the view changes");
                }
                // Check before enumerating the entries. A sync that finishes during the
                // enumeration cannot certify the partial list already taken for this transfer.
                complete = completePrimary(p);
                if (pull.epoch() > slot.epoch && slot.state == ReplicaState.ACTIVE) {
                    catchUp(p, slot);
                }
                slot.epoch = Math.max(slot.epoch, pull.epoch());
                overtakeLaterEpoch(p, slot);
                marks = Map.copyOf(slot.eventMarks);
            }
            // Receipts before the versions too: a receipt never travels without the write it covers.
            var receipts = handover.export(p);
            List<EntryVersion> versions = versions(p);
            boolean opened = transfers.open(
                    pull.transfer(),
                    p,
                    new Transfers.Snapshot(Transfers.differing(versions, pull.leaves()), loader(p), marks, receipts));
            if (!opened) {
                return new Failure("gives " + Transfers.MAX_SERVED + " copies already: ask partition " + p + " later");
            }
        }
        Transfers.Chunk chunk = transfers.chunk(pull.transfer(), p, pull.seq());
        if (chunk == null) {
            return new Failure("transfer " + pull.transfer() + " of partition " + p + " unknown here: start over");
        }
        long epoch;
        synchronized (slot) {
            slot.epoch = Math.max(slot.epoch, pull.epoch());
            overtakeLaterEpoch(p, slot);
            epoch = slot.epoch;
            complete &= completePrimary(p);
        }
        return new Copy(p, epoch, chunk.entries(), chunk.eventMarks(), chunk.handover(), chunk.last(), complete);
    }

    /** The Merkle leaves of this node's copy of a partition, before a hand-off: empty when it holds none. */
    private Message handleDigest(Digest digest) {
        if (refused(digest.partition(), 0, "a digest")) {
            return new Failure("Digest refused: no such partition");
        }
        return new Leaves(ownLeaves(digest.partition()));
    }

    // --- leaving ------------------------------------------------------------------------------

    /**
     * Sends each {@code LEAVING} copy to the owners that have not acknowledged it as it is now, and
     * drops the copies every owner has. Runs after each view change and periodically (every second).
     */
    public void handOff() {
        for (int p = 0; p < slots.length; p++) {
            handOff(p);
        }
    }

    private void handOff(int partition) {
        if (dropEmpty(partition)) {
            return;
        }
        Slot slot = slots[partition];
        Map<String, EventMark> marks;
        long epoch;
        long version;
        List<Member> targets;
        synchronized (slot) {
            if (frozen || slot.state != ReplicaState.LEAVING || slot.handing) {
                return;
            }
            List<Member> owners = table.replicas(partition);
            if (owners.isEmpty()) {
                return; // no data member to give it to: keep it
            }
            if (store.isEmpty(partition)) {
                drop(partition, slot);
                return;
            }
            version = slot.version;
            targets = owners.stream()
                    .filter(m -> !isSelf(m) && !Long.valueOf(version).equals(slot.delivered.get(m.uuid())))
                    .toList();
            if (targets.isEmpty()) {
                drop(partition, slot);
                return;
            }
            slot.handing = true;
            epoch = slot.epoch;
            marks = Map.copyOf(slot.eventMarks);
        }
        // Versions only, read outside the lock; each chunk reads its values when it goes.
        var receipts = handover.export(partition); // before the versions: never a receipt without its write
        Transfers.Snapshot snapshot = new Transfers.Snapshot(versions(partition), loader(partition), marks, receipts);
        AtomicInteger pending = new AtomicInteger(targets.size());
        for (Member target : targets) {
            CopyTransfers.Outgoing outgoing = new CopyTransfers.Outgoing(epoch, snapshot);
            copyTransfers.push(target, partition, () -> outgoing).whenComplete((kept, error) -> {
                synchronized (slot) {
                    if (Boolean.TRUE.equals(kept) && slot.state == ReplicaState.LEAVING) {
                        slot.delivered.put(target.uuid(), version);
                    }
                    if (pending.decrementAndGet() > 0) {
                        return;
                    }
                    slot.handing = false;
                    if (slot.state == ReplicaState.LEAVING && deliveredToAll(partition, slot)) {
                        drop(partition, slot);
                    }
                }
            });
        }
    }

    /**
     * Caller holds the lock; the copy is empty and about to be dropped without a transfer. A member
     * that claimed the partition and has heard of no later epoch since may be the only one to know
     * that epoch: a primary of the other side of a network split that ends with nothing to hand over.
     * Its epoch must still reach the owners, as it would with a copy: an empty {@link HandOff} to the
     * primary of {@code owners}, which claims a higher epoch if it numbers its events in a lower one.
     * Returns the sending, to run once the lock is released; {@code null} when none is due.
     */
    private Runnable epochNotice(int partition, Slot slot, PartitionTable owners) {
        Member primary = owners.primary(partition);
        if (slot.eventEpoch == 0 || slot.epoch != slot.eventEpoch || primary == null || isSelf(primary)) {
            return null;
        }
        HandOff notice = new HandOff(partition, slot.epoch, List.of(), Map.of(), List.of());
        return () -> messenger.send(primary.address(), notice);
    }

    /**
     * Drops a {@code LEAVING} copy that holds nothing, once there is an owner to tell of its epoch
     * ({@link #epochNotice}); whether it did.
     */
    private boolean dropEmpty(int partition) {
        Slot slot = slots[partition];
        Runnable notice;
        synchronized (slot) {
            if (frozen
                    || slot.state != ReplicaState.LEAVING
                    || slot.handing
                    || table.replicas(partition).isEmpty()
                    || !store.isEmpty(partition)) {
                return false;
            }
            notice = epochNotice(partition, slot, table);
            drop(partition, slot);
        }
        if (notice != null) {
            notice.run();
        }
        return true;
    }

    /** Caller holds the lock. Every owner of the current table has the copy as it is now. */
    private boolean deliveredToAll(int partition, Slot slot) {
        List<Member> owners = table.replicas(partition);
        if (owners.isEmpty()) {
            return false;
        }
        for (Member m : owners) {
            if (!isSelf(m) && !Long.valueOf(slot.version).equals(slot.delivered.get(m.uuid()))) {
                return false;
            }
        }
        return true;
    }

    /** Caller holds the lock. */
    private void drop(int partition, Slot slot) {
        if (!store.isEmpty(partition)) {
            store.clear(partition);
            slot.version++;
        }
        slot.state = null;
        slot.delivered.clear();
        slot.missing.clear();
        slot.refused.clear();
        slot.ready.complete(null);
    }

    /**
     * A hand-off from another member. Refused once this node leaves: a copy acknowledged here would
     * leave with it, so its sender keeps it and hands it on once the view no longer counts this node.
     */
    private Message receiveHandOff(HandOff handOff) {
        if (refused(handOff.partition(), handOff.epoch(), "a hand-off")) {
            return new Failure("Hand-off refused: partition or epoch out of bounds");
        }
        if (departing || membership.inMaintenance()) {
            return new Failure("leaving the cluster: hand partition " + handOff.partition() + " to another owner");
        }
        if (recovering()) {
            // It may still discard its recovered copies, and what it merged with them.
            return new Failure("recovering its persistent maps: hand partition " + handOff.partition() + " later");
        }
        return handleHandOff(handOff);
    }

    /**
     * Keeps a handed-off copy: merged into this node's copy if it holds one, else kept as a
     * {@code LEAVING} copy that this node hands on to the owners it knows.
     */
    private Message handleHandOff(HandOff handOff) {
        int p = handOff.partition();
        if (self.lite()) {
            return new Failure("a lite member holds no partition");
        }
        Handover.AfterMerge after = handover.adopt(p, handOff.handover());
        Slot slot = slots[p];
        boolean handOn;
        synchronized (slot) {
            if (membership.inMaintenance()) return new Failure("Member in maintenance");
            handOn = slot.state == null;
            if (handOn && frozen) {
                // Frozen: merge into a copy held here, never take a new one.
                return new Failure("Placement frozen");
            }
            if (handOn) {
                slot.state = ReplicaState.LEAVING;
                slot.delivered.clear();
            }
            slot.epoch = Math.max(slot.epoch, handOff.epoch());
            handOff.eventMarks().forEach(slot::noteEvent);
            int[] refused = {0};
            boolean[] changed = {false};
            store.inBatch(p, () -> {
                for (StoredEntry e : handOff.entries()) {
                    try {
                        changed[0] |= storeIfNewer(p, slot, e.map(), e.key(), e.value(), true);
                    } catch (StoreFullException full) {
                        refused[0]++;
                    }
                }
            });
            after.merged(handOff.last() && refused[0] == 0 && !slot.lacks());
            if (changed[0]) {
                rewritten(p);
            }
            overtakeLaterEpoch(p, slot);
            if (refused[0] > 0) {
                // Not acknowledged: the sender keeps its copy and hands it again until it all fits.
                int n = refused[0];
                LOG.log(
                        System.Logger.Level.WARNING,
                        () -> n + " entr(ies) of partition " + p + " handed over could not be stored here (store"
                                + " full): refused, the sender keeps its copy and tries again");
                return new Failure(n + " entries of partition " + p + " refused: store full");
            }
        }
        if (handOn || handOff.last() && state(p) == ReplicaState.LEAVING) {
            scheduler.execute("partition-handoff", () -> handOff(p));
        }
        return new Ack();
    }

    // --- backup and restore -------------------------------------------------------------------

    /** Caller holds the slot. PASSIVE stops new writes, but a migration already running can still be filling it. */
    private boolean completePrimary(int partition) {
        Slot slot = slots[partition];
        return isPrimary(partition) && slot.state == ReplicaState.ACTIVE && !slot.lacks();
    }

    private static IllegalStateException incompletePrimary(int partition) {
        return new IllegalStateException("No complete active primary for partition " + partition
                + ": wait for synchronization before backing up");
    }

    /**
     * The entries of {@code maps} in a partition, as its copies in the current table hold them,
     * merged as a sync merges them. Completes exceptionally when the partition has no copy in the
     * table, or its primary did not give a complete active copy within {@code timeout}; a backup that does not
     * answer is skipped. The entries of a destroyed map that a copy still holds are left out.
     */
    public CompletableFuture<List<StoredEntry>> backupCopy(
            int partition, java.util.function.Predicate<String> wanted, Duration timeout) {
        java.util.function.Predicate<String> maps = map -> map.equals(Floors.MAP) || wanted.test(map);
        List<Member> replicas = table.replicas(partition);
        if (replicas.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("partition " + partition + " has no copy in the table"));
        }
        List<CompletableFuture<List<StoredEntry>>> copies = new ArrayList<>();
        for (Member replica : replicas) {
            boolean required = copies.isEmpty(); // the first replica is the primary
            if (isSelf(replica)) {
                synchronized (slots[partition]) {
                    if (required && !completePrimary(partition)) {
                        return CompletableFuture.failedFuture(incompletePrimary(partition));
                    }
                    List<StoredEntry> kept = new ArrayList<>();
                    if (slots[partition].state != null) {
                        for (String map : store.maps(partition)) {
                            if (maps.test(map)) store.forEach(partition, map, kept::add);
                        }
                    }
                    copies.add(CompletableFuture.completedFuture(kept));
                }
            } else {
                copies.add(pullWhole(replica, partition, timeout, required, maps));
            }
        }
        CompletableFuture<List<StoredEntry>> primary = copies.getFirst();
        List<CompletableFuture<List<StoredEntry>>> backups = copies.subList(1, copies.size()).stream()
                .map(f -> f.exceptionally(error -> {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Backup of partition " + partition + " without a copy: "
                                    + (error == null
                                            ? "unknown"
                                            : error.getClass().getSimpleName()));
                    return List.of();
                }))
                .toList();
        CompletableFuture<?>[] all = new CompletableFuture<?>[backups.size() + 1];
        all[0] = primary;
        for (int i = 0; i < backups.size(); i++) {
            all[i + 1] = backups.get(i);
        }
        return CompletableFuture.allOf(all).thenApply(done -> {
            Map<String, Map<java.nio.ByteBuffer, StoredEntry>> merged = new java.util.TreeMap<>();
            List<List<StoredEntry>> lists = new ArrayList<>();
            lists.add(primary.join());
            backups.forEach(b -> lists.add(b.join()));
            for (List<StoredEntry> list : lists) {
                for (StoredEntry e : list) {
                    if (!maps.test(e.map())) {
                        continue;
                    }
                    merged.computeIfAbsent(e.map(), m -> new LinkedHashMap<>())
                            .merge(java.nio.ByteBuffer.wrap(e.key()), e, (kept, other) -> {
                                Versioned winner = newer(partition, e.map(), e.key(), kept.value(), other.value());
                                return winner == kept.value() ? kept : other;
                            });
                }
            }
            Map<java.nio.ByteBuffer, StoredEntry> destroyed = merged.remove(Floors.MAP);
            List<StoredEntry> entries = new ArrayList<>();
            merged.forEach((map, byKey) -> {
                StoredEntry floor = destroyed == null
                        ? null
                        : destroyed.get(java.nio.ByteBuffer.wrap(Floors.key(map, new byte[0])));
                for (StoredEntry e : byKey.values()) {
                    if (floor == null || e.value().timestamp() > floor.value().timestamp()) entries.add(e);
                }
            });
            return entries;
        });
    }

    /**
     * The entries of {@code maps} in the copy {@code replica} holds of a partition, pulled whole in
     * chunks and without touching its epoch; fails when it is not all there within {@code timeout}.
     */
    private CompletableFuture<List<StoredEntry>> pullWhole(
            Member replica,
            int partition,
            Duration timeout,
            boolean required,
            java.util.function.Predicate<String> maps) {
        List<StoredEntry> entries = new ArrayList<>();
        AtomicBoolean expired = new AtomicBoolean();
        scheduler.schedule(timeout, () -> expired.set(true));
        return copyTransfers
                .pull(replica, partition, new byte[0], new CopyTransfers.Target() {
                    @Override
                    public boolean wanted() {
                        return !expired.get() && currentView.contains(replica.uuid());
                    }

                    @Override
                    public long epoch() {
                        return 0; // a reader: no effect on the epoch
                    }

                    @Override
                    public void merge(Copy chunk) {
                        if (required && !chunk.completePrimary()) {
                            throw incompletePrimary(partition);
                        }
                        synchronized (entries) {
                            // Only the backed-up maps stay in the heap, chunk by chunk.
                            for (StoredEntry e : chunk.entries()) {
                                if (maps.test(e.map())) entries.add(e);
                            }
                        }
                    }
                })
                .thenApply(complete -> {
                    if (!complete) {
                        throw new IllegalStateException(
                                replica + " did not give its copy of partition " + partition + " within " + timeout);
                    }
                    synchronized (entries) {
                        return List.copyOf(entries);
                    }
                });
    }

    /** Of two versions of an entry, the one a merge keeps. */
    private Versioned newer(int partition, String map, byte[] key, Versioned kept, Versioned other) {
        if (conflicts.resolves(map)) {
            return conflicts.resolve(partition, map, key, kept, other);
        }
        return other.supersedes(kept) || (other.removed() && !kept.removed() && !kept.supersedes(other)) ? other : kept;
    }

    /**
     * Merges entries into every copy of a partition in the current table, as a hand-off does: an
     * entry replaces a copy's only when it is newer. Completes once every copy acknowledged, and
     * exceptionally when the partition has no copy in the table or one did not acknowledge.
     */
    public CompletableFuture<Void> restore(int partition, List<StoredEntry> entries, Duration timeout) {
        List<Member> replicas = table.replicas(partition);
        if (replicas.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("partition " + partition + " has no copy in the table"));
        }
        List<CompletableFuture<Void>> acks = new ArrayList<>();
        CopyTransfers.Outgoing outgoing =
                new CopyTransfers.Outgoing(0, Transfers.Snapshot.of(entries, Map.of(), List.of()));
        for (Member replica : replicas) {
            CompletableFuture<Boolean> kept = isSelf(replica)
                    ? CompletableFuture.completedFuture(
                            handleHandOff(new HandOff(partition, 0, entries, Map.of(), List.of())) instanceof Ack)
                    : copyTransfers.restore(replica, partition, outgoing, timeout);
            acks.add(kept.thenAccept(ok -> {
                if (!ok) {
                    throw new IllegalStateException(
                            replica + " did not take partition " + partition + " within " + timeout);
                }
            }));
        }
        return CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new));
    }

    // --- helpers ------------------------------------------------------------------------------

    /**
     * Whether this member still decides whether to keep the copies it recovered from its disk. Once
     * it no longer does, they are kept or discarded already ({@link Restart}).
     */
    private boolean recovering() {
        Restart r = restart;
        return r != null && r.recovering();
    }

    /** The members of both lists that {@code view} counts, without duplicates. */
    private static List<Member> union(List<Member> a, List<Member> b, ClusterView view) {
        Map<String, Member> all = new LinkedHashMap<>();
        for (Member m : a) {
            if (view.contains(m.uuid())) {
                all.putIfAbsent(m.uuid(), m);
            }
        }
        for (Member m : b) {
            all.put(m.uuid(), m);
        }
        return List.copyOf(all.values());
    }

    private List<Member> others(List<Member> members) {
        return members.stream().filter(m -> !isSelf(m)).toList();
    }

    private static List<String> uuids(List<Member> members) {
        return members.stream().map(Member::uuid).toList();
    }

    private boolean isSelf(Member m) {
        return m != null && m.uuid().equals(self.uuid());
    }

    /** How long a pull waits for a copy before the sync goes on without it. */
    private Duration pullTimeout() {
        return config.callTimeout().dividedBy(2);
    }
}
