package io.fginc.legio.internal.data;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStats;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.data.DataMessages.BackupAck;
import io.fginc.legio.internal.data.DataMessages.Backups;
import io.fginc.legio.internal.data.DataMessages.BatchRequest;
import io.fginc.legio.internal.data.DataMessages.BatchResponse;
import io.fginc.legio.internal.data.DataMessages.CompareMaps;
import io.fginc.legio.internal.data.DataMessages.ConsistentRequest;
import io.fginc.legio.internal.data.DataMessages.Copy;
import io.fginc.legio.internal.data.DataMessages.Destroy;
import io.fginc.legio.internal.data.DataMessages.Destroyed;
import io.fginc.legio.internal.data.DataMessages.Discard;
import io.fginc.legio.internal.data.DataMessages.Dropped;
import io.fginc.legio.internal.data.DataMessages.FlushRequest;
import io.fginc.legio.internal.data.DataMessages.FlushResponse;
import io.fginc.legio.internal.data.DataMessages.KeyOutcome;
import io.fginc.legio.internal.data.DataMessages.MapComparison;
import io.fginc.legio.internal.data.DataMessages.MapRequest;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import io.fginc.legio.internal.data.DataMessages.ObjectList;
import io.fginc.legio.internal.data.DataMessages.ObjectQuery;
import io.fginc.legio.internal.data.DataMessages.PageRequest;
import io.fginc.legio.internal.data.DataMessages.PageResponse;
import io.fginc.legio.internal.data.DataMessages.PageStart;
import io.fginc.legio.internal.data.DataMessages.PartitionPage;
import io.fginc.legio.internal.data.DataMessages.Probe;
import io.fginc.legio.internal.data.DataMessages.Refused;
import io.fginc.legio.internal.data.DataMessages.Scan;
import io.fginc.legio.internal.data.DataMessages.ScanResult;
import io.fginc.legio.internal.data.DataMessages.Slice;
import io.fginc.legio.internal.data.DataMessages.StatsRequest;
import io.fginc.legio.internal.data.DataMessages.StatsResult;
import io.fginc.legio.internal.data.DataMessages.Superseded;
import io.fginc.legio.internal.data.DataMessages.Unavailable;
import io.fginc.legio.internal.data.DataMessages.Unflushed;
import io.fginc.legio.internal.data.DataMessages.WriteReceipt;
import io.fginc.legio.internal.data.DataMessages.Writer;
import io.fginc.legio.internal.data.MapOperation.Outcome;
import io.fginc.legio.internal.data.MapOperation.Stamp;
import io.fginc.legio.internal.data.Replication.Observed;
import io.fginc.legio.internal.data.WriteReceipts.Applied;
import io.fginc.legio.internal.data.WriteReceipts.Attempt;
import io.fginc.legio.internal.data.WriteReceipts.Lookup;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.MessageTooLarge;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.Undelivered;
import io.fginc.legio.internal.partition.Conflicts;
import io.fginc.legio.internal.partition.Floors;
import io.fginc.legio.internal.partition.Handover;
import io.fginc.legio.internal.partition.KeyOrders;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionService.BackupVerdict;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.internal.partition.Restart;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.MapTracer;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.QueryStore;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;

/**
 * Runs map operations: routes each one to its key's primary, executes it under the partition lock,
 * and coordinates backup acknowledgements for the requested level.
 *
 * <p>A member that receives an operation for a partition it does not own answers "not primary" and
 * the caller retries with its refreshed view, until {@code operationTimeout}. A retried write may
 * apply twice if the first attempt's answer was lost.
 *
 * <p>A lite member is never primary: it always routes. Scans only ask data members. With no data
 * member in the cluster, operations fail with {@link #NO_DATA_MEMBER} once {@code operationTimeout}
 * is reached.
 *
 * <p><b>Expiry.</b> An entry's {@link Expiry} is fixed by the primary when it writes the entry and
 * replicated with it. An expired entry is invisible at once: the primary hands operations the
 * removal marker of its version, turns it into that marker and tells the backups ({@link Discard}).
 * {@link #expire()} purges the rest in the background. Only the primary makes a removal marker of an
 * expired entry, with its event: a backup keeps the entry until it is told, so that the next primary has
 * it to expire if this one crashes first. A backup that was told nothing for {@link #BACKUP_EXPIRY_DELAY_MILLIS}
 * purges the entry itself. Max idle is judged by the primary only, from the reads it served and, after it
 * took a partition over, from that moment (it does not know the reads its predecessor served).
 *
 * <p><b>Eviction.</b> A write that leaves a map over its per-partition share of
 * {@link MapConfig#maxSize()} evicts entries sampled at random, ranked by the map's
 * {@link io.fginc.legio.spi.EvictionPolicy}; the backups forget them too. An evicted key leaves no
 * removal marker: a stale copy of it (from a network split) may come back.
 *
 * <p><b>Change of lifetime.</b> {@link MapOperation.SetTtl} writes a new version of the entry with the
 * same value: copies, journal and conflicts treat it as any write. The external store and the listeners,
 * which only follow values, do not hear of it; near caches do when the entry expires sooner.
 */
public final class MapService implements Maps, LocalPartitions {

    private static final System.Logger LOG = System.getLogger(MapService.class.getName());

    /** Message of the {@link LegioException} thrown when the cluster has only lite members. */
    public static final String NO_DATA_MEMBER = "No data member in the cluster: start a node with liteMember=false";

    /** Why a set sent again after a lost answer ends with an unknown outcome. */
    static final String UNKNOWN_WRITE =
            "the primary no longer knows whether the attempt whose answer was lost applied: read the key again";

    private final LegioConfig config;
    private final boolean boundedMaps;
    /** The journal of the persistent maps syncs each change before it is confirmed. */
    private final boolean syncsEachWrite;
    /** How long a write without consistency level waits for its backups: half the caller's call timeout. */
    private final Duration backupPatience;

    private final Clock clock;
    private final PauseFence pauseFence;
    private final KeyMeter keyMeter;

    /** The native memory of the off-heap maps now. */
    private final Supplier<MemberInfo.OffHeap> offHeap;

    private final ToIntFunction<String> minimumCopies;
    /** When the last of the warnings about refused backup copies was logged; written by any handler thread, a lost update only logs twice. */
    private volatile long lastBackupRefusalLog = Long.MIN_VALUE / 2;

    private final HybridClock hybridClock;
    private final Scheduler scheduler;
    private final Membership membership;
    private final PartitionService partitions;
    private final PartitionStore store;
    private final KeyOrders orders;
    /** The same store, seen for its indexes: attributes of a written value are read before the lock. */
    private final QueryStore<?> indexes;

    private final Messenger messenger;
    private final Replication replication;
    private final MapEvents events;
    private final MapQueries queries;
    private final MatchingEntries matching;
    private final MapFollows follows;
    private final Quorums quorums;
    private final Ownership[] ownership;
    private final ConcurrentHashMap<String, MapConfig> settings = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, MapCounters> counters = new ConcurrentHashMap<>();
    private volatile OwnedCount ownedCount = new OwnedCount(null, 0);
    /** Where {@link #expire()} goes on: partition, map and store cursor; only the timer thread uses it. */
    private int expiryPartition;

    private String expiryMap;
    private long expiryCursor;
    /** Whether the last run of {@link #expire()} stopped before it had visited every partition. */
    private boolean expiryBehind;
    /**
     * Most entries to examine counted in the current round, and in the one before. The pace follows the
     * larger: falling as the purge moves on, it would make the last partitions wait for several rounds.
     */
    private long expiryEntries;

    private long expiryLastEntries;
    /** When the last run began, and the time it asked for before the next one. */
    private long expiryRanAt;

    private long expiryPauseMillis;
    /** Runs left before the entries to examine are counted again. */
    private long expiryRuns;
    /** When the current round of {@link #expire()} over all partitions began (0: none yet), and how long the last one took. */
    private volatile long expiryRoundBegan;

    private volatile long expiryRoundMillis;

    private volatile boolean running = true;
    /** Turns entry processors into code; installed by the API before the node starts. */
    private volatile Processors processors;
    /** Reads the conditions of {@link #invokeOnMatches}; installed by the API before the node starts. */
    private volatile Selections selections;
    /** Calls the external stores of the maps; installed by the API before the node starts. */
    private volatile Stores stores;

    private final WriteBehind writeBehind;
    private final ConflictResolution conflicts;

    /** Entries looked at to pick one to evict. */
    static final int EVICTION_SAMPLE = 15;

    /** Entries a write evicts from its partition while the off-heap memory is near its limit. */
    private static final int MEMORY_EVICTIONS = 2;

    /** Least time between two warnings about backup copies this member's full store refused. */
    private static final long BACKUP_REFUSAL_LOG_INTERVAL_MILLIS = 60_000;

    /**
     * How long after the end of its time to live a backup purges an entry without word from the primary:
     * the message was lost, or this member's clock is ahead.
     */
    static final long BACKUP_EXPIRY_DELAY_MILLIS = 60_000;

    /** Entries {@link #expire()} examines per run, up to ten times as many when it comes late. */
    static final int EXPIRY_BUDGET = 10_000;

    /** Entries {@link #expire()} examines per hold of a partition lock. */
    static final int EXPIRY_CHUNK = 1_000;

    /** Longest time between two runs of {@link #expire()}. */
    public static final Duration EXPIRY_PERIOD = Duration.ofSeconds(1);

    /** Shortest time between two runs: they examine at most a million entries per second. */
    private static final long EXPIRY_MIN_PAUSE_MILLIS = 10;

    /** Time in which the runs of {@link #expire()} aim to go round every partition, however many entries they hold. */
    static final long EXPIRY_ROUND_MILLIS = 30_000;

    /** What this member knows of one partition's ownership; guarded by the partition lock. */
    private static final class Ownership {
        /** The table {@link #primary} was read from. */
        PartitionTable table;

        boolean primary;
        /** When this member last became primary ({@link Clock#millis()}). */
        long primarySince;
        /** Evaluated key operations, read and incremented under this partition's lock. */
        long operations;
        /** Picks the entries sampled for eviction. */
        final SplittableRandom random = new SplittableRandom();
        /** Entries dropped without a trace (evicted, purged, cleared): a load made before is stale. */
        long removals;

        /** The writes without a level this copy knows were applied. */
        final WriteReceipts receipts;

        Ownership(long receiptRetentionMillis) {
            receipts = new WriteReceipts(receiptRetentionMillis);
        }
    }

    /** Caller holds the partition lock. */
    long operations(int partition) {
        return ownership[partition].operations;
    }

    /** Number of partitions this member is primary for, in {@code table}. */
    private record OwnedCount(PartitionTable table, int count) {}

    /**
     * @param clock       physical time: operation deadlines, tombstone ages
     * @param hybridClock dates the writes
     * @param scheduler   serves the waits: retries, backups, scans
     * @param events      gives out and delivers the events of the writes
     */
    public MapService(
            LegioConfig config,
            Clock clock,
            HybridClock hybridClock,
            Scheduler scheduler,
            Membership membership,
            PartitionService partitions,
            PartitionStore store,
            KeyOrders orders,
            Messenger messenger,
            MapEvents events,
            Supplier<MemberInfo.OffHeap> offHeap,
            ToIntFunction<String> minimumCopies) {
        this.config = config;
        this.boundedMaps = config.maps().values().stream().anyMatch(map -> map.maxSize() > 0);
        this.syncsEachWrite = config.persistence() && config.persistenceSync() == PersistenceSync.ALWAYS;
        this.backupPatience = config.callTimeout().dividedBy(2);
        this.offHeap = offHeap;
        this.minimumCopies = minimumCopies;
        this.clock = clock;
        this.pauseFence = new PauseFence(clock, config.callTimeout());
        this.keyMeter = new KeyMeter(clock);
        this.hybridClock = hybridClock;
        this.scheduler = scheduler;
        this.membership = membership;
        this.partitions = partitions;
        this.store = store;
        this.orders = orders;
        this.indexes = store instanceof QueryStore<?> indexed ? indexed : null;
        this.messenger = messenger;
        this.events = events;
        this.replication = new Replication(partitions, store, events, messenger, scheduler);
        this.quorums = new Quorums(config, membership, this::settings);
        this.writeBehind = new WriteBehind(
                partitions,
                store,
                replication,
                hybridClock,
                clock,
                scheduler,
                messenger,
                () -> membership.self().uuid(),
                this::settings,
                this::storeOf,
                map -> quorums.refusal(map, false) != null,
                config.operationTimeout());
        this.conflicts = new ConflictResolution(
                config,
                this::settings,
                writeBehind,
                clock,
                hybridClock,
                () -> membership.self().uuid(),
                partitions.floors());
        this.queries = new MapQueries(config, clock, scheduler, membership, partitions, indexes, messenger, this);
        this.matching = new MatchingEntries(config, clock, hybridClock, membership, partitions, messenger, this);
        this.follows = new MapFollows(config, clock, scheduler, membership, partitions, messenger, events, this);
        this.ownership = new Ownership[config.partitionCount()];
        // Past this, no caller sends an attempt again: it gave up.
        long retention = config.operationTimeout()
                .multipliedBy(2)
                .plus(config.callTimeout())
                .toMillis();
        long started = hybridClock.now();
        for (int i = 0; i < ownership.length; i++) {
            ownership[i] = new Ownership(retention);
            // Copies kept on disk across a restart: the writes applied before it are not recorded.
            if (!store.isEmpty(i)) ownership[i].receipts.knownSince(started);
        }
    }

    public void registerHandlers() {
        messenger.register(MapResponse.TYPE);
        messenger.register(BackupAck.TYPE);
        messenger.register(ScanResult.TYPE);
        messenger.register(PageResponse.TYPE);
        messenger.register(StatsResult.TYPE);
        messenger.register(MapComparison.TYPE);
        messenger.register(CompareMaps.TYPE, this::localComparison);
        messenger.register(BatchResponse.TYPE);
        messenger.register(
                MapRequest.TYPE,
                r -> toCaller(
                        r,
                        serve(
                                null,
                                r.sentAt(),
                                Attempt.of(r.writer(), r.sentAt(), r.resentSince()),
                                r.map(),
                                r.key(),
                                r.operation())));
        messenger.register(BatchRequest.TYPE, this::handleBatch);
        messenger.register(DataMessages.Requeue.TYPE, writeBehind::handleRequeue);
        messenger.register(FlushRequest.TYPE, this::handleFlush);
        messenger.register(FlushResponse.TYPE);
        messenger.register(
                ConsistentRequest.TYPE,
                r -> toCaller(
                        r.request(),
                        serve(
                                r.level(),
                                r.issuedAt(),
                                null,
                                r.request().map(),
                                r.request().key(),
                                r.request().operation())));
        messenger.register(Unavailable.TYPE);
        messenger.register(Refused.TYPE);
        messenger.register(Superseded.TYPE);
        messenger.register(Copy.TYPE);
        messenger.register(Probe.TYPE, replication::probe);
        messenger.register(Backup.TYPE, this::handleBackup);
        messenger.register(Backups.TYPE, this::handleBackups);
        messenger.register(Discard.TYPE, this::handleDiscard);
        messenger.register(Scan.TYPE, this::handleScan);
        messenger.register(Destroy.TYPE, this::handleDestroy);
        messenger.register(Destroyed.TYPE);
        messenger.register(ObjectQuery.TYPE, this::handleObjects);
        messenger.register(ObjectList.TYPE);
        messenger.register(PageRequest.TYPE, this::handlePage);
        messenger.register(StatsRequest.TYPE, r -> new StatsResult(localStats(r.map())));
        queries.registerHandlers();
        matching.registerHandlers();
        follows.registerHandlers();
    }

    /** The split-brain protection of the maps, as this member sees it. */
    public Quorums quorums() {
        return quorums;
    }

    @Override
    public boolean hasQuorum(String map) {
        return quorums.present(map);
    }

    /** How often {@link #watchPauses} runs. */
    public static Duration pausePeriod(Duration callTimeout) {
        return PauseFence.period(callTimeout);
    }

    /** Runs every {@link #pausePeriod}: a run late by {@code callTimeout} or more fences map operations ({@link PauseFence}). */
    public void watchPauses() {
        pauseFence.tick();
    }

    /**
     * Whether this member is back from a stop of {@code callTimeout} or more, and writes nothing yet:
     * no write, no clear, no read that may load from the map's store. A member alone in its view is
     * not fenced: nobody else could have taken its partitions. Plain reads go on (they may be stale
     * until its view is refreshed, as before).
     */
    private boolean backFromPause() {
        return membership.view().members().size() > 1 && pauseFence.fenced();
    }

    /**
     * {@link #backFromPause} for {@code operation} on {@code map} at {@code now}, a reading of
     * {@link #clock} just taken: a read is fenced only when it may load. Cheapest test first.
     */
    private boolean fenced(String map, MapOperation operation, long now) {
        return pauseFence.fenced(now)
                && (!operation.isRead() || storeOf(map) != null)
                && membership.view().members().size() > 1;
    }

    private LegioException pausedRefusal() {
        return new LegioException("This member was stopped for callTimeout (" + config.callTimeout()
                + ") or more: it writes nothing until callTimeout after it");
    }

    /** Operations called after this fail fast. */
    public void stop() {
        running = false;
        queries.stop();
        events.stop();
    }

    /** Installs the runtime of entry processors; set once, before the node starts. */
    public void runProcessorsWith(Processors runtime) {
        if (this.processors != null) {
            throw new IllegalStateException("The entry processor runtime is already set");
        }
        this.processors = runtime;
    }

    /** Installs the runtime of the maps' conflict resolvers; set once, before the node starts. */
    public void runResolversWith(Resolvers runtime) {
        conflicts.runWith(runtime);
    }

    /** Gives the reserved map {@code map} its own rule to settle copies; the same on every member, before the node starts. */
    public void settleWith(String map, Precedence rule) {
        conflicts.settleWith(map, rule);
    }

    /** The destroyed objects of this member's partitions. */
    public Floors floors() {
        return partitions.floors();
    }

    /** How the maps with a {@link io.fginc.legio.spi.ConflictResolver} settle two copies of an entry. */
    public Conflicts conflicts() {
        return conflicts;
    }

    /** Installs the runtime of the maps' external stores; set once, before the node starts. */
    public void runStoresWith(Stores runtime) {
        if (this.stores != null) {
            throw new IllegalStateException("The map store runtime is already set");
        }
        this.stores = runtime;
    }

    /** The external store of {@code map}, {@code null} when it has none here. */
    private Store storeOf(String map) {
        Stores runtime = stores;
        return runtime == null || settings(map).store() == null ? null : runtime.of(map);
    }

    /** Whether a map of the configuration queues its writes for a store: the periodic flush is needed. */
    public boolean writesBehind() {
        return config.maps().values().stream()
                .anyMatch(c -> c.store() != null && c.store().writeBehind());
    }

    /**
     * The copy of a partition this member serves changed outside its own writes (entries merged
     * from another copy): what depends on its content is read again. Caller holds the lock.
     */
    public void rewritten(int partition) {
        writeBehind.rewritten(partition);
    }

    /**
     * Passes with each copy of a partition the writes it records ({@link WriteReceipts}), so that
     * the member that serves it next answers an attempt sent again as its predecessor would; and
     * tells this service of each {@linkplain #rewritten rewritten} partition.
     */
    public Handover handover() {
        return new Handover() {
            @Override
            public List<Handover.Payload> export(int partition) {
                return partitions.withLock(
                        partition, () -> List.of(new Handover.Payload(ownership[partition].receipts.export(), true)));
            }

            @Override
            public AfterMerge adopt(int partition, List<byte[]> items) {
                return complete -> {
                    long now = clock.millis();
                    WriteReceipts receipts = ownership[partition].receipts;
                    for (byte[] item : items) {
                        try {
                            receipts.adopt(item, now, complete);
                        } catch (IOException e) {
                            // The copy matters more than its receipts: keep it, and trust no absence before now.
                            receipts.knownSince(hybridClock.now());
                            LOG.log(
                                    System.Logger.Level.WARNING,
                                    "Unreadable write receipts with a copy of partition " + partition
                                            + ": attempts sent again that began before are reported unknown ("
                                            + e.getMessage() + ")");
                        }
                    }
                };
            }

            @Override
            public void rewritten(int partition) {
                MapService.this.rewritten(partition);
            }
        };
    }

    /** Stores the write-behind writes that are due; meant to run every {@link #WRITE_BEHIND_TICK}. */
    public void flushWriteBehind() {
        if (running) writeBehind.flush(false);
    }

    /** Stores every queued write-behind write of the partitions this member serves, once: before a graceful leave. */
    public void flushAllWriteBehind() {
        writeBehind.flush(true);
    }

    /** How often {@link #flushWriteBehind} should run. */
    public static final Duration WRITE_BEHIND_TICK = WriteBehind.TICK;

    @Override
    public long loadAll(String map) {
        requireClientWrite(map);
        Store external = storeOf(map);
        if (external == null) {
            throw new LegioException("Map '" + map + "' has no MapLoader on this member");
        }
        List<byte[]> keys;
        try {
            keys = external.loadAllKeys();
        } catch (Exception | LinkageError e) {
            throw new LegioException("MapLoader of " + map + " could not list its keys: " + e, e);
        }
        // a read loads every missing key on its primary, in batches; the map's entries stay as they are
        for (int from = 0; from < keys.size(); from += LOAD_ALL_CHUNK) {
            invokeAll(
                    null,
                    map,
                    keys.subList(from, Math.min(keys.size(), from + LOAD_ALL_CHUNK)),
                    new MapOperation.ContainsKey());
        }
        return keys.size();
    }

    /** Keys {@link #loadAll} sends at a time. */
    static final int LOAD_ALL_CHUNK = 10_000;

    @Override
    public long loadAll(String map, List<byte[]> keys, boolean replace) {
        requireClientWrite(map);
        long held = 0;
        for (int from = 0; from < keys.size(); from += LOAD_ALL_CHUNK) {
            List<byte[]> chunk = keys.subList(from, Math.min(keys.size(), from + LOAD_ALL_CHUNK));
            for (KeyResult result : invokeAll(null, map, chunk, new MapOperation.Load(replace))) {
                if (result.flag()) held++;
            }
        }
        return held;
    }

    /**
     * Asks each partition's primary for what its queue holds, and again of the primary of the moment for the
     * partitions left, until none is. A round in which no partition ends and no member that is still writing gave
     * anything to its store is no progress. Runs in maintenance and on a PASSIVE cluster, as the periodic flush does.
     */
    @Override
    public void flush(String map) {
        MapStoreConfig own = settings(map).store();
        if (own != null && !own.writeBehind()) return; // nothing is ever queued
        Map<Integer, Unflushed> left = new TreeMap<>();
        for (int p = 0; p < partitions.partitionCount(); p++) left.put(p, new Unflushed(p, Unflushed.ALL));
        Map<String, Long> storedBy = new HashMap<>();
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        String reason = "";
        Throwable lastError = null;
        while (true) {
            if (!running) throw new LegioException("Legio node is stopped");
            Map<Member, List<Unflushed>> byPrimary = new LinkedHashMap<>();
            PartitionTable table = membership.joined() ? partitions.table() : null;
            for (Unflushed asked : left.values()) {
                Member primary = table == null ? null : table.primary(asked.partition());
                if (primary != null) {
                    byPrimary.computeIfAbsent(primary, m -> new ArrayList<>()).add(asked);
                }
            }
            Map<Member, CompletableFuture<Message>> calls = new LinkedHashMap<>();
            byPrimary.forEach((member, asked) -> {
                if (!isSelf(member)) {
                    calls.put(member, messenger.request(member.address(), new FlushRequest(map, asked)));
                }
            });
            Map<Member, FlushResponse> answers = new LinkedHashMap<>();
            byPrimary.forEach((member, asked) -> {
                if (isSelf(member)) answers.put(member, handleFlush(new FlushRequest(map, asked)));
            });
            for (Map.Entry<Member, CompletableFuture<Message>> call : calls.entrySet()) {
                try {
                    Message answer = messenger.await(call.getKey().address(), call.getValue());
                    if (answer instanceof FlushResponse response) {
                        answers.put(call.getKey(), response);
                    } else {
                        lastError = new IOException(call.getKey() + " could not flush " + map + ": " + answer);
                    }
                } catch (IOException e) {
                    if (Thread.currentThread().isInterrupted()) throw new LegioException("Interrupted", e);
                    lastError = e; // storing a value twice is harmless: its partitions are asked again
                }
            }
            boolean progress = false;
            List<String> failures = new ArrayList<>();
            for (Map.Entry<Member, FlushResponse> answered : answers.entrySet()) {
                Member member = answered.getKey();
                FlushResponse answer = answered.getValue();
                List<Unflushed> asked = byPrimary.get(member);
                progress |= answer.left().size() < asked.size();
                Long before = storedBy.put(member.uuid(), answer.stored());
                progress |= answer.stored() > 0 && before != null && before != answer.stored();
                asked.forEach(partition -> left.remove(partition.partition()));
                answer.left().forEach(partition -> left.put(partition.partition(), partition));
                if (answer.failed()) failures.add(member.host() + ":" + member.port() + ": " + answer.reason());
                if (!answer.reason().isEmpty()) reason = answer.reason();
            }
            if (!failures.isEmpty()) {
                throw new LegioException("Flush of " + map + " failed, its writes are kept and tried again: "
                        + String.join("; ", failures));
            }
            if (left.isEmpty()) return;
            if (progress) {
                deadline = clock.nanos() + config.operationTimeout().toNanos();
            } else if (clock.nanos() > deadline) {
                if (membership.joined() && membership.view().dataMembers().isEmpty()) {
                    throw new LegioException(NO_DATA_MEMBER);
                }
                throw new LegioException(
                        "Flush of " + map + " not confirmed for " + left.size() + " partition(s) after "
                                + config.operationTimeout() + " without progress"
                                + (reason.isEmpty() ? "" : " (" + reason + ")") + ": their writes may still be queued",
                        lastError);
            }
            sleep(50);
        }
    }

    private FlushResponse handleFlush(FlushRequest request) {
        return writeBehind.handleFlush(
                request, this::backFromPause, config.callTimeout().dividedBy(BATCH_SHARE));
    }

    // --- caller side --------------------------------------------------------------------------

    @Override
    public Result invoke(Consistency level, String map, byte[] key, MapOperation operation) {
        return invoke(level, map, key, operation, true);
    }

    @Override
    public Result invokeConditional(String map, byte[] key, MapOperation operation) {
        return invoke(null, map, key, operation, false);
    }

    /** Allow only control records needed to complete jobs that were already running. */
    void requireClientWrite(String map) {
        if (membership.inMaintenance()
                && !map.startsWith(io.fginc.legio.spi.ServiceDirectory.Capability.CONTROL_PREFIX))
            throw new LegioException("Member in maintenance");
        requireWritable();
    }

    private void requireWritable() {
        if (membership.clusterState() == io.fginc.legio.ClusterState.PASSIVE) throw new Maps.ReadOnlyException();
    }

    private Result invoke(Consistency level, String map, byte[] key, MapOperation operation, boolean retryOnFailure) {
        if (!operation.isRead()) requireClientWrite(map);
        MapTracer tracer = config.mapTracer();
        if (tracer == null) return route(level, map, key, operation, retryOnFailure);
        MapTracer.Span span;
        try {
            span = tracer.start(operation.label());
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.DEBUG, "Cannot start map trace");
            return route(level, map, key, operation, retryOnFailure);
        }
        boolean success = false;
        try {
            Result result = route(level, map, key, operation, retryOnFailure);
            success = true;
            return result;
        } finally {
            try {
                span.end(success);
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.DEBUG, "Cannot finish map trace");
            }
        }
    }

    /** This member and its process, as the writer of the writes it sends without a level. */
    private Writer writer() {
        String self = membership.self().uuid();
        return new Writer(self, membership.generation(self));
    }

    private Result route(Consistency level, String map, byte[] key, MapOperation operation, boolean retryOnFailure) {
        return waitFor(new Route(level, map, key, operation, retryOnFailure));
    }

    /**
     * An operation as its caller sees it: attempts, one after the other, until one gives the result. Every
     * rule of a retry is here, once, for the callers that wait ({@link #waitFor}) and for those that do
     * not ({@link #advance}).
     */
    private interface Attempts<T> {

        /** Starts an attempt: sends its requests. Throws to give up. */
        void send();

        /** Completes, whatever the answers, when {@link #receive} has none left to wait for; null for no request. */
        CompletableFuture<?> sent();

        /** Ends the attempt: the result, or null to make another. Waits for the answers. Throws to give up. */
        T receive();

        /** Waits before the next attempt. */
        void pause();
    }

    private static <T> T waitFor(Attempts<T> attempts) {
        while (true) {
            attempts.send();
            T result = attempts.receive();
            if (result != null) return result;
            attempts.pause();
        }
    }

    /**
     * {@link #waitFor} without a thread while the other members work: the end of the requests starts one
     * for the next step. Goes on from the end of an attempt already sent when {@code answered}.
     */
    private <T> void advance(Attempts<T> attempts, boolean answered, CompletableFuture<T> result) {
        T value;
        try {
            while (true) {
                if (!answered) attempts.send();
                CompletableFuture<?> sent = attempts.sent();
                if (sent != null && !sent.isDone()) {
                    // Completed by a thread of the transport, that must not wait.
                    sent.whenComplete(
                            (answer, failure) -> scheduler.execute("map-async", () -> advance(attempts, true, result)));
                    return;
                }
                value = attempts.receive();
                if (value != null) break;
                attempts.pause();
                answered = false;
            }
        } catch (RuntimeException | Error failure) {
            result.completeExceptionally(failure);
            return;
        }
        result.complete(value);
    }

    @Override
    public CompletableFuture<Result> invokeAsync(Consistency level, String map, byte[] key, MapOperation operation) {
        var result = new CompletableFuture<Result>();
        try {
            if (!operation.isRead()) requireClientWrite(map);
            advance(new Route(level, map, key, operation, true), false, result);
        } catch (RuntimeException | Error refused) {
            result.completeExceptionally(refused);
        }
        return result;
    }

    /** One operation on one key, by its primary. */
    private final class Route implements Attempts<Result> {
        private final Consistency level;
        private final String map;
        private final byte[] key;
        private final MapOperation operation;
        private final boolean retryOnFailure;
        private final long deadline;
        private final int partition;
        private long now = clock.nanos();
        // With a level, keep the original issue time across redirects. A TCP request can arrive long
        // after its caller timed out and successfully submitted a newer value to another primary.
        // Without one, each attempt carries its own date and, sent again after a lost answer, the date
        // of that lost attempt, which names the write on every copy of the partition.
        private long issuedAt;
        private long resentSince = Long.MAX_VALUE;
        private Writer writer;
        private Exception lastError;
        // Of the attempt in progress. No request when this member is the primary, or nobody is.
        private Member primary;
        private long sentAt;
        private CompletableFuture<Message> request;

        Route(Consistency level, String map, byte[] key, MapOperation operation, boolean retryOnFailure) {
            this.level = level;
            this.map = map;
            this.key = key;
            this.operation = operation;
            this.retryOnFailure = retryOnFailure;
            this.deadline = now + config.operationTimeout().toNanos();
            this.issuedAt = level != null && !operation.isRead() ? hybridClock.now() : Long.MAX_VALUE;
            this.partition = partitions.partitionOf(key);
        }

        @Override
        public CompletableFuture<?> sent() {
            return request;
        }

        @Override
        public void pause() {
            sleep(50);
            now = clock.nanos();
        }

        @Override
        public void send() {
            request = null;
            if (!running) {
                if (resentSince != Long.MAX_VALUE) throw new UnknownOutcomeException(map, "Set", lastError);
                throw new LegioException("Legio node is stopped");
            }
            if (fenced(map, operation, now)) {
                // possibly a request read only now, sent before the stop: its caller gave up
                if (resentSince != Long.MAX_VALUE) throw new UnknownOutcomeException(map, "Set", pausedRefusal());
                throw pausedRefusal();
            }
            quorums.check(map, operation.isRead());
            primary = membership.joined() ? partitions.table().primary(partition) : null;
            if (primary == null) return;
            sentAt = level == null && !operation.isRead() ? hybridClock.now() : issuedAt;
            if (isSelf(primary)) return;
            // Only an answer from another member can be lost: a local attempt records nothing,
            // unless it sends again a remote one.
            if (writer == null && level == null && operation instanceof MapOperation.Set) {
                writer = writer();
            }
            request = messenger.request(
                    primary.address(),
                    level == null
                            ? new MapRequest(map, key, operation, true, sentAt, resentSince, writer)
                            : new ConsistentRequest(level, issuedAt, new MapRequest(map, key, operation)));
        }

        @Override
        public Result receive() {
            if (primary != null) {
                try {
                    Maps.NotEnoughCopiesException missing = null;
                    Message answer = request == null
                            ? serve(
                                    level,
                                    sentAt,
                                    resentSince == Long.MAX_VALUE ? null : Attempt.of(writer, sentAt, resentSince),
                                    map,
                                    key,
                                    operation)
                            : messenger.await(primary.address(), request);
                    if (answer instanceof Superseded) {
                        if (level == null && operation instanceof MapOperation.Set) {
                            throw new UnknownOutcomeException(map, "Set", new IOException(UNKNOWN_WRITE));
                        }
                        throw new Maps.SupersededException(map);
                    }
                    if (answer instanceof Refused refused && refused.reason().equals(Maps.ReadOnlyException.REASON))
                        throw new Maps.ReadOnlyException();
                    if (answer instanceof Refused refused)
                        throw new LegioException((operation.isRead() ? "Read of " : "Write to ") + map + " refused: "
                                + refused.reason());
                    if (answer instanceof Unavailable unavailable)
                        missing = new Maps.NotEnoughCopiesException(level, partition, unavailable);
                    if (missing != null) {
                        // A member may be dying: once it is gone, the copies that remain are enough.
                        boolean again = level == Consistency.AVAILABLE
                                && !missing.refused()
                                && (!missing.applied() || operation instanceof MapOperation.Set);
                        if (!again || clock.nanos() > deadline) throw missing;
                        issuedAt = hybridClock.now(); // a new try, answered: nothing of the last one is on its way
                        return null;
                    }
                    MapResponse response = (MapResponse) answer;
                    if (response.primary()) {
                        return new Result(response.value(), response.flag(), response.epoch(), response.cacheMillis());
                    }
                } catch (MessageTooLarge e) {
                    // never sent, and sending it again fails the same way
                    throw new LegioException(
                            (operation.isRead() ? "Read of " : "Write to ") + map + " refused: " + e.getMessage(), e);
                } catch (Undelivered e) {
                    lastError = e; // the primary never ran it: sending it again cannot apply it twice
                } catch (IOException e) {
                    if (!retryOnFailure || !operation.repeatable() || (level != null && !operation.isRead())) {
                        throw new UnknownOutcomeException(map, operation.label(), e);
                    }
                    lastError = e;
                    if (resentSince == Long.MAX_VALUE) resentSince = sentAt; // the lost attempt names the write
                }
            }
            if (clock.nanos() > deadline) {
                if (resentSince != Long.MAX_VALUE) throw new UnknownOutcomeException(map, "Set", lastError);
                if (membership.joined() && membership.view().dataMembers().isEmpty()) {
                    throw new LegioException(NO_DATA_MEMBER);
                }
                if (config.persistent(map) && restarting()) {
                    throw new LegioException("The persistent map " + map + " waits for the members of the cluster"
                            + " to come back after its restart (persistenceRecoveryTimeout "
                            + config.persistenceRecoveryTimeout() + ")");
                }
                throw new LegioException(
                        "No owner of partition " + partition + " answered within " + config.operationTimeout(),
                        lastError);
            }
            return null;
        }
    }

    @Override
    public Subscription subscribe(String map, boolean local, boolean includeValues, EventSink sink) {
        return events.subscribe(map, local, includeValues, sink);
    }

    @Override
    public Subscription subscribe(String map, EventFilter filter, boolean includeValues, EventSink sink) {
        return events.subscribe(map, filter, includeValues, sink);
    }

    @Override
    public Subscription follow(String map, EventFilter.Matching filter, FollowSink sink) {
        return follows.follow(map, filter, sink);
    }

    /** Tells the followed maps which partitions nobody serves any more; meant to run every second. */
    public void refreshFollows() {
        follows.refresh();
    }

    /** Installs the runtime of the listeners' predicates; set once, before the node starts. */
    public void runEventPredicatesWith(EventPredicates runtime) {
        events.runPredicatesWith(runtime);
    }

    @Override
    public List<KeyResult> invokeAll(Consistency level, String map, List<byte[]> keys, MapOperation operation) {
        Map<Integer, Map<ByteBuffer, byte[]>> byPartition = new HashMap<>();
        for (byte[] key : keys) {
            byPartition
                    .computeIfAbsent(partitions.partitionOf(key), p -> new LinkedHashMap<>())
                    .putIfAbsent(ByteBuffer.wrap(key), key);
        }
        List<Slice> slices = new ArrayList<>(byPartition.size());
        byPartition.forEach((p, k) -> slices.add(new Slice(p, List.copyOf(k.values()), false)));
        return batch(level, map, operation, slices);
    }

    @Override
    public List<KeyResult> invokeOnEntries(Consistency level, String map, MapOperation operation) {
        List<Slice> slices = new ArrayList<>(partitions.partitionCount());
        for (int p = 0; p < partitions.partitionCount(); p++) {
            slices.add(new Slice(p, null, true));
        }
        return batch(level, map, operation, slices);
    }

    /**
     * Sends each slice to its partition's primary, grouped by member, at most {@link
     * Messenger#PIECE_BYTES} of keys per request ({@link #firstPiece}), and sends what comes back
     * to retry (partitions that moved, the rest of a long batch, members that could not be reached)
     * to the primaries of the moment, until every slice ran; gives up after {@code operationTimeout}
     * without progress. A member that received its slices and did not answer may have run them: they
     * are sent again only for an {@linkplain MapOperation#idempotent idempotent} operation without a
     * level, else the outcome is unknown.
     */
    private List<KeyResult> batch(Consistency level, String map, MapOperation operation, List<Slice> slices) {
        if (!operation.isRead()) requireClientWrite(map);
        return slices.isEmpty() ? new ArrayList<>() : waitFor(new Batch(level, map, operation, slices));
    }

    /** One {@link #batch}: an attempt sends one request to each member concerned. */
    private final class Batch implements Attempts<List<KeyResult>> {
        private final Consistency level;
        private final String map;
        private final MapOperation operation;
        private final boolean datedSet;
        // Each request of a write is dated when it leaves, so that a primary reading it callTimeout
        // late can tell. With a level too, unlike a single key: the keys sent again never ran, and a
        // long batch would otherwise end up with requests late as soon as they leave.
        // Only a set without a level names its writer (write receipts).
        private final Writer writer;
        private final List<KeyResult> results = new ArrayList<>();
        // Each request carries one retry date. Keep the keys of an unanswered request together
        // across redirects, separate from the rest of the batch that has not run yet.
        private record Pending(long resentSince, List<Slice> slices) {}

        private final ArrayDeque<Pending> queue = new ArrayDeque<>();
        private long deadline = clock.nanos() + config.operationTimeout().toNanos();
        private Throwable lastError;
        // Of the attempt in progress.
        private long resentSince;
        private long sentAt;
        private int before;
        private List<Slice> pending;
        private Map<Member, List<Slice>> byPrimary;
        private Map<Member, CompletableFuture<Message>> calls;
        private List<BatchResponse> answers;

        Batch(Consistency level, String map, MapOperation operation, List<Slice> slices) {
            this.level = level;
            this.map = map;
            this.operation = operation;
            this.datedSet = level == null && operation instanceof MapOperation.Set;
            this.writer = datedSet ? writer() : null;
            queue.add(new Pending(Long.MAX_VALUE, slices));
        }

        @Override
        public CompletableFuture<?> sent() {
            return calls.isEmpty()
                    ? null
                    : CompletableFuture.allOf(calls.values().toArray(CompletableFuture[]::new));
        }

        /** A long batch answered in parts goes on at once. */
        @Override
        public void pause() {
            if (results.size() == before) sleep(50);
        }

        @Override
        public void send() {
            Pending group = queue.removeFirst();
            resentSince = group.resentSince();
            before = results.size();
            if (!running) {
                if (resentSince != Long.MAX_VALUE) throw new UnknownOutcomeException(map, "batch Set", lastError);
                throw new LegioException("Legio node is stopped");
            }
            if (fenced(map, operation, clock.nanos())) {
                if (!operation.isRead() && (resentSince != Long.MAX_VALUE || !results.isEmpty())) {
                    throw new UnknownOutcomeException(map, "batch " + operation.label(), pausedRefusal());
                }
                throw pausedRefusal();
            }
            quorums.check(map, operation.isRead());
            byPrimary = new LinkedHashMap<>();
            pending = new ArrayList<>();
            PartitionTable table = membership.joined() ? partitions.table() : null;
            for (Slice slice : group.slices()) {
                Member primary = table == null ? null : table.primary(slice.partition());
                if (primary == null) {
                    pending.add(slice);
                } else {
                    byPrimary.computeIfAbsent(primary, m -> new ArrayList<>()).add(slice);
                }
            }
            sentAt = operation.isRead() ? Long.MAX_VALUE : hybridClock.now();
            calls = new LinkedHashMap<>();
            Map<Member, List<Slice>> local = new LinkedHashMap<>();
            byPrimary.replaceAll((member, all) -> firstPiece(all, pending));
            byPrimary.forEach((member, part) -> {
                if (isSelf(member)) {
                    local.put(member, part);
                } else {
                    calls.put(
                            member,
                            messenger.request(
                                    member.address(),
                                    new BatchRequest(level, sentAt, resentSince, map, operation, part, writer)));
                }
            });
            answers = new ArrayList<>();
            // A local request cannot lose its answer: it records nothing, unless it sends again a remote one.
            Writer localWriter = resentSince == Long.MAX_VALUE ? null : writer;
            local.forEach((member, part) -> answers.add(
                    handleBatch(new BatchRequest(level, sentAt, resentSince, map, operation, part, localWriter))));
        }

        @Override
        public List<KeyResult> receive() {
            for (Map.Entry<Member, CompletableFuture<Message>> call : calls.entrySet()) {
                try {
                    Message answer = messenger.await(call.getKey().address(), call.getValue());
                    if (answer instanceof BatchResponse response) {
                        answers.add(response);
                        continue;
                    }
                    lastError = new IOException(call.getKey() + " could not run the batch: " + answer);
                } catch (IOException e) {
                    if (Thread.currentThread().isInterrupted()) throw new LegioException("Interrupted", e);
                    lastError = e;
                }
                boolean neverRan = lastError instanceof Undelivered;
                if (!neverRan && !operation.isRead() && (level != null || !operation.idempotent())) {
                    throw new UnknownOutcomeException(map, "batch " + operation.label(), lastError);
                }
                List<Slice> sent = byPrimary.get(call.getKey());
                if (datedSet && !neverRan && resentSince == Long.MAX_VALUE) {
                    queue.addLast(new Pending(sentAt, sent)); // the lost attempt names these keys
                } else {
                    pending.addAll(sent);
                }
            }
            for (BatchResponse answer : answers) {
                for (KeyOutcome o : answer.outcomes()) {
                    switch (o.status()) {
                        case TRUE, FALSE ->
                            results.add(new KeyResult(o.key(), o.value(), o.status() == KeyOutcome.Status.TRUE));
                        case UNAVAILABLE -> {
                            if (o.value() != null) { // refused: the reason comes in the value
                                throw new LegioException(map + " refused a key of the batch: "
                                        + new String(o.value(), StandardCharsets.UTF_8));
                            }
                            throw new LegioException(level + " requires "
                                    + level.required(config.backupCount() + 1) + " copies of a partition of " + map
                                    + "; operation may have been partially applied");
                        }
                        case SUPERSEDED -> {
                            if (!datedSet) {
                                throw new LegioException("A newer version superseded this write to " + map);
                            }
                            throw new UnknownOutcomeException(map, "batch Set", new IOException(UNKNOWN_WRITE));
                        }
                    }
                }
                pending.addAll(answer.retry());
            }
            if (!pending.isEmpty()) queue.addLast(new Pending(resentSince, pending));
            if (queue.isEmpty()) {
                return results;
            }
            if (results.size() > before) {
                // a long batch answered in parts: a full delay for the rest
                deadline = clock.nanos() + config.operationTimeout().toNanos();
                return null;
            }
            if (clock.nanos() > deadline) {
                if (queue.stream().anyMatch(g -> g.resentSince() != Long.MAX_VALUE)) {
                    throw new UnknownOutcomeException(map, "batch Set", lastError);
                }
                if (membership.joined() && membership.view().dataMembers().isEmpty()) {
                    throw new LegioException(NO_DATA_MEMBER);
                }
                if (config.persistent(map) && restarting()) {
                    throw new LegioException("The persistent map " + map + " waits for the members of the cluster"
                            + " to come back after its restart (persistenceRecoveryTimeout "
                            + config.persistenceRecoveryTimeout() + ")");
                }
                throw new LegioException(
                        queue.stream().mapToInt(g -> g.slices().size()).sum()
                                + " slices of " + map + " found no primary within "
                                + config.operationTimeout(),
                        lastError);
            }
            return null;
        }
    }

    /**
     * The first slices of {@code slices} whose keys (and values, for a {@code putAll}) hold {@link
     * Messenger#PIECE_BYTES}, at least one
     * key, so that a batch request stays small; the rest, a slice cut if need be, goes to {@code
     * rest}, for the next round.
     */
    static List<Slice> firstPiece(List<Slice> slices, List<Slice> rest) {
        List<Slice> piece = new ArrayList<>();
        long bytes = 0;
        for (int s = 0; s < slices.size(); s++) {
            Slice slice = slices.get(s);
            List<byte[]> keys = slice.keys();
            if (keys == null) { // every key of the partition, named by the primary
                piece.add(slice);
                continue;
            }
            List<byte[]> values = slice.values();
            int taken = 0;
            while (taken < keys.size()) {
                long size = keys.get(taken).length
                        + Integer.BYTES
                        + (values == null ? 0 : values.get(taken).length + Integer.BYTES);
                if (bytes > 0 && bytes + size > Messenger.PIECE_BYTES) break;
                bytes += size;
                taken++;
            }
            if (taken == keys.size()) {
                piece.add(slice);
                continue;
            }
            if (taken > 0) {
                piece.add(slice.head(taken));
            }
            rest.add(slice.from(taken));
            rest.addAll(slices.subList(s + 1, slices.size()));
            break;
        }
        return piece;
    }

    /** Installs the reader of the conditions of {@link #invokeOnMatches}; set once, before the node starts. */
    public void runSelectionsWith(Selections runtime) {
        if (this.selections != null) {
            throw new IllegalStateException("The selection runtime is already set");
        }
        this.selections = runtime;
    }

    @Override
    public Matched invokeOnMatches(Consistency level, String map, byte[] selection, MapOperation operation) {
        return matching.run(level, map, selection, operation);
    }

    // --- what MatchingEntries needs -----------------------------------------------------------

    /** Fails when this member may not send {@code operation} now: stopped, back from a pause, too few members. */
    void checkServing(String map, MapOperation operation) {
        if (!running) throw new LegioException("Legio node is stopped");
        if (fenced(map, operation, clock.nanos())) throw pausedRefusal();
        quorums.check(map, operation.isRead());
    }

    /** Why {@code what} of the map found no primary within {@code operationTimeout}. */
    LegioException unserved(String map, String what, Throwable lastError) {
        if (membership.joined() && membership.view().dataMembers().isEmpty()) {
            return new LegioException(NO_DATA_MEMBER);
        }
        if (config.persistent(map) && restarting()) {
            return new LegioException("The persistent map " + map + " waits for the members of the cluster"
                    + " to come back after its restart (persistenceRecoveryTimeout "
                    + config.persistenceRecoveryTimeout() + ")");
        }
        return new LegioException(
                what + " of " + map + " found no primary within " + config.operationTimeout(), lastError);
    }

    /** The wait before asking again a partition nobody served. */
    void pause() {
        sleep(50);
    }

    void awaitBackups(List<CompletableFuture<Void>> backups) {
        replication.await(backups, backupPatience);
    }

    /** The operation and its condition, read once for all the entries of a request. */
    Prepared prepare(MapOperation operation, String map, byte[] selection) {
        Selections runtime = selections;
        if (runtime == null) return Prepared.refused("no runtime reads predicates on this member");
        Selection condition;
        QueryStore.Plan plan;
        try {
            condition = runtime.prepare(selection);
            plan = indexes == null ? null : indexes.plan(map, condition.condition());
        } catch (Exception | LinkageError e) {
            return Prepared.refused("the predicate cannot be read on this member: " + e);
        }
        Prepared code = prepare(operation);
        if (code != null && code.processor() == null) {
            return Prepared.refused("the entry processor cannot be read on this member: " + code.failure());
        }
        return new Prepared(code == null ? null : code.processor(), null, null, condition, plan, null);
    }

    /**
     * The first {@code limit} keys of {@code map} after {@code after} in a partition this member serves, in
     * the order of their bytes: among those {@code plan} finds in an index, else among all. {@code null} when
     * this member does not serve the partition. Some may be gone when their turn comes. Call {@link #keysRead}
     * after the last one.
     */
    List<byte[]> keysAfter(String map, int partition, byte[] after, QueryStore.Plan plan, int limit) {
        boolean[] served = {false};
        while (true) {
            List<byte[]> keys = partitions.withLock(partition, () -> {
                served[0] = partitions.serves(partition, map) && !partitions.lacks(partition, map);
                if (!served[0]) return null;
                primarySince(partition, clock.millis());
                Collection<byte[]> found = plan == null ? null : plan.candidates(partition);
                if (found != null) return smallest(found, after, limit);
                return orders.keysAfter(partition, map, after, limit, clock.nanos());
            });
            if (keys != null || !served[0]) return keys;
        }
    }

    /** Whoever read the keys of the partition with {@link #keysAfter} handled the last one. */
    void keysRead(String map, int partition) {
        partitions.withLock(partition, () -> orders.drop(partition, map));
    }

    /** The first {@code limit} of {@code keys} after {@code after}, in order. */
    private static List<byte[]> smallest(Collection<byte[]> keys, byte[] after, int limit) {
        // a heap whose head is the largest kept
        PriorityQueue<byte[]> kept = new PriorityQueue<>(KEY_ORDER.reversed());
        for (byte[] key : keys) {
            if (after != null && KEY_ORDER.compare(key, after) <= 0) continue;
            if (kept.size() == limit) {
                if (KEY_ORDER.compare(key, kept.peek()) >= 0) continue;
                kept.poll();
            }
            kept.add(key);
        }
        List<byte[]> sorted = new ArrayList<>(kept);
        sorted.sort(KEY_ORDER);
        return sorted;
    }

    /** Live entries among some keys; {@code next}: where to read on in the list of keys. */
    record Piece(List<KeyValue> entries, int next) {}

    /**
     * The live entries of {@code keys} from {@code from} on, up to {@code maxBytes} of keys and values, one at
     * least; {@code null} when this member does not serve the partition. Changes no statistics and no idle time.
     */
    Piece readPiece(String map, int partition, List<byte[]> keys, int from, int maxBytes) {
        return partitions.withLock(partition, () -> {
            if (!partitions.serves(partition, map)) return null;
            long now = clock.millis();
            primarySince(partition, now);
            List<KeyValue> entries = new ArrayList<>();
            long bytes = 0;
            int next = from;
            while (next < keys.size() && bytes < maxBytes) {
                byte[] key = keys.get(next++);
                Versioned v = store.get(partition, map, key);
                if (v != null && !v.removed() && !isExpired(partition, map, key, v, now)) {
                    entries.add(new KeyValue(key, v.value()));
                    bytes += key.length + v.value().length;
                }
            }
            return new Piece(entries, next);
        });
    }

    /** One entry, if it is still there and matches under the lock; else {@link #skipped}. */
    Message executeMatching(
            Consistency level,
            long issuedAt,
            String map,
            byte[] key,
            MapOperation operation,
            Prepared prepared,
            List<CompletableFuture<Void>> backups) {
        try {
            return execute(level, issuedAt, null, map, key, operation, prepared, true, null, backups);
        } catch (UncheckedIOException | StoreFullException refused) {
            return new Refused(refused.getMessage()); // the store cannot keep this write: not applied
        }
    }

    boolean skipped(Message answer) {
        return answer == SKIPPED;
    }

    boolean quorumLost(Message answer) {
        return answer == NO_QUORUM;
    }

    /** Installs the class-filtered query codec; set once, before the node starts. */
    public void installQueryCodec(QueryCodec codec) {
        queries.install(codec);
    }

    @Override
    public QueryResult query(String map, byte[] query) {
        return queries.query(map, query);
    }

    /** Builds and drops the indexes of the partitions as their primary moves; meant to run every second. */
    public void maintainIndexes() {
        queries.maintain();
    }

    /**
     * The live, unexpired entries of {@code map} in a partition this member serves, read under the
     * partition lock: those whose key {@code candidates} gives, or all when it is {@code null} or
     * gives {@code null}. {@code null} when this member does not serve the partition. Reading
     * changes no statistics and no idle time.
     */
    List<KeyValue> readPrimary(String map, int partition, Supplier<java.util.Collection<byte[]>> candidates) {
        return partitions.withLock(partition, () -> {
            if (!partitions.serves(partition, map) || partitions.lacks(partition, map)) {
                return null;
            }
            long now = clock.millis();
            primarySince(partition, now);
            java.util.Collection<byte[]> keys = candidates == null ? null : candidates.get();
            List<KeyValue> entries = new ArrayList<>();
            if (keys == null) {
                store.forEach(partition, map, e -> {
                    if (!e.value().removed() && !isExpired(partition, map, e.key(), e.value(), now)) {
                        entries.add(new KeyValue(e.key(), e.value().value()));
                    }
                });
            } else {
                for (byte[] key : keys) {
                    Versioned v = store.get(partition, map, key);
                    if (v != null && !v.removed() && !isExpired(partition, map, key, v, now)) {
                        entries.add(new KeyValue(key, v.value()));
                    }
                }
            }
            return entries;
        });
    }

    @Override
    public long size(String map) {
        return scanAll(Scan.Kind.SIZE, map).stream()
                .mapToLong(ScanResult::count)
                .sum();
    }

    @Override
    public MapStats stats(String map) {
        return askAll(new StatsRequest(map), () -> new StatsResult(localStats(map)), StatsResult.class, () -> {})
                .stream()
                .map(StatsResult::stats)
                .reduce(MapStats.EMPTY, MapStats::plus);
    }

    private MapComparison localComparison(CompareMaps query) {
        return new MapComparison(query.names().stream().map(this::localStats).toList());
    }

    /** One round, without retry. Never present incomplete counters as cluster totals. */
    public List<MapStats> compare(List<String> names) {
        var view = membership.view();
        var query = new CompareMaps(names);
        var totals = new ArrayList<>(java.util.Collections.nCopies(names.size(), MapStats.EMPTY));
        try {
            for (var peer : askOnce(query, () -> localComparison(query), MapComparison.class)) {
                if (peer.rows().size() != names.size()) return List.of();
                for (int i = 0; i < totals.size(); i++)
                    totals.set(i, totals.get(i).plus(peer.rows().get(i)));
            }
        } catch (LegioException unavailable) {
            return List.of();
        }
        return view.equals(membership.view()) ? totals : List.of();
    }

    @Override
    public MapStats localStats(String map) {
        PartitionTable table = partitions.table();
        String self = membership.self().uuid();
        long[] sums = new long[4];
        String queue = WriteBehind.queueOf(map);
        for (int p = 0; p < partitions.partitionCount(); p++) {
            int partition = p;
            boolean primary = isSelf(table.primary(p));
            boolean backup = !primary && table.isReplica(p, self);
            partitions.withLock(p, () -> {
                int live = store.liveCount(partition, map);
                sums[primary ? 0 : 1] += primary || backup ? live : 0;
                sums[2] += store.estimatedBytes(partition, map);
                if (primary) sums[3] += store.liveCount(partition, queue);
            });
        }
        MapCounters c = counters.get(map);
        if (c == null) c = new MapCounters();
        return new MapStats(
                sums[0],
                sums[1],
                sums[2],
                c.hits.sum(),
                c.misses.sum(),
                c.puts.sum(),
                c.removals.sum(),
                c.expirations.sum(),
                c.evictions.sum(),
                c.processed.sum(),
                c.events.sum(),
                events.listeners(map),
                sums[3]);
    }

    @Override
    public List<KeyValue> entries(String map) {
        return queries.entries(map);
    }

    /** Most entries in one page. */
    static final int MAX_PAGE = 10_000;

    /** Key and value bytes after which a member stops filling its answer to a page (at least one entry). */
    static final int MAX_PAGE_BYTES = 4 << 20;

    /** The order of pages within a partition. */
    private static final Comparator<byte[]> KEY_ORDER = Arrays::compareUnsigned;

    /**
     * Reads partition windows in turn until the page is full. The first window is the partition of
     * {@code from}; the next ones are sized from the entries per partition seen so far, so that the
     * members read about {@code limit} entries in all rather than {@code limit} each.
     */
    @Override
    public EntryPage page(String map, Cursor from, int limit) {
        Objects.requireNonNull(from, "from");
        if (limit < 1) throw new IllegalArgumentException("limit < 1: " + limit);
        int count = partitions.partitionCount();
        if (from.partition() >= count) {
            throw new IllegalArgumentException("No partition " + from.partition() + " in a map of " + count);
        }
        int wanted = Math.min(limit, MAX_PAGE);
        List<KeyValue> entries = new ArrayList<>();
        List<Cursor> after = new ArrayList<>();
        Cursor at = from;
        int window = firstWindow(map, wanted, count);
        long read = 0;
        int covered = 0;
        while (true) {
            int end = Math.min(count, at.partition() + window);
            EntryPage part = readWindow(map, at, wanted - entries.size(), end);
            entries.addAll(part.entries());
            after.addAll(part.after());
            Cursor next = part.next();
            if (next == null || entries.size() >= wanted || next.after() != null || next.partition() < end) {
                return new EntryPage(entries, after, next);
            }
            // the window was read whole and the page has room: size the next one from what was seen
            read += part.entries().size();
            covered += end - at.partition();
            window = read == 0
                    ? Math.min(count, window * 4)
                    : (int) Math.min(count, (wanted - entries.size()) * (long) covered * 5 / (4 * read) + 1);
            at = next;
        }
    }

    /**
     * Partitions the first window of a page spans: enough for {@code wanted} entries at the density
     * of the map in the copies this member holds (a quarter more), one when it holds none.
     */
    private int firstWindow(String map, int wanted, int count) {
        PartitionTable table = partitions.table();
        String self = membership.self().uuid();
        long live = 0;
        int held = 0;
        for (int p = 0; p < count; p++) {
            if (table.isReplica(p, self)) {
                int partition = p;
                held++;
                live += partitions.withLock(p, () -> store.liveCount(partition, map));
            }
        }
        return live == 0 ? 1 : (int) Math.min(count, wanted * (long) held * 5 / (4 * live) + 1);
    }

    /** One bounded page from a single partition, never spilling into its neighbour. */
    public EntryPage partitionPage(String map, Cursor from) {
        return readWindow(map, from, Math.min(256, MAX_PAGE), from.partition() + 1);
    }

    /**
     * Asks the primaries of the partitions from {@code from} up to {@code end} (excluded), each for
     * at most {@code limit} entries, and keeps the leading partitions they answered, in order; a
     * partition whose primary moved or did not answer is asked again of the primary of the moment.
     * Reads are repeatable: nothing here can apply twice. Gives up after {@code operationTimeout}
     * when the first partition cannot be read.
     */
    private EntryPage readWindow(String map, Cursor from, int limit, int end) {
        int count = partitions.partitionCount();
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        Throwable lastError = null;
        while (true) {
            if (!running) throw new LegioException("Legio node is stopped");
            awaitJoined(deadline);
            quorums.check(map, true);
            Map<Member, List<PageStart>> byPrimary = new LinkedHashMap<>();
            PartitionTable table = partitions.table();
            for (int p = from.partition(); p < end; p++) {
                Member primary = table.primary(p);
                if (primary == null) break; // the page ends before: nothing after it is read
                byPrimary
                        .computeIfAbsent(primary, m -> new ArrayList<>())
                        .add(new PageStart(p, p == from.partition() ? from.after() : null));
            }
            Map<Member, CompletableFuture<Message>> calls = new LinkedHashMap<>();
            Map<Integer, PartitionPage> read = new HashMap<>();
            byPrimary.forEach((member, starts) -> {
                if (!isSelf(member)) {
                    calls.put(member, messenger.request(member.address(), new PageRequest(map, limit, starts)));
                }
            });
            byPrimary.forEach((member, starts) -> {
                if (isSelf(member)) {
                    handlePage(new PageRequest(map, limit, starts))
                            .partitions()
                            .forEach(pp -> read.put(pp.partition(), pp));
                }
            });
            for (Map.Entry<Member, CompletableFuture<Message>> call : calls.entrySet()) {
                try {
                    if (scheduler.await(call.getValue()) instanceof PageResponse response) {
                        response.partitions().forEach(pp -> read.put(pp.partition(), pp));
                    }
                } catch (ExecutionException e) {
                    lastError = e.getCause(); // a read: its partitions are simply asked again
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new LegioException("Interrupted", e);
                }
            }
            EntryPage page = assemble(from, limit, end, count, read);
            if (page != null) return page;
            if (clock.nanos() > deadline) {
                throw new LegioException(
                        "No primary of partition " + from.partition() + " of " + map + " answered within "
                                + config.operationTimeout(),
                        lastError);
            }
            sleep(50);
        }
    }

    /**
     * The page made of the partitions read from {@code from} up to {@code end}, in order, up to the
     * first one not read or read in part; {@code null} when nothing could be read, not even the
     * first partition.
     */
    private static EntryPage assemble(Cursor from, int limit, int end, int count, Map<Integer, PartitionPage> read) {
        List<KeyValue> entries = new ArrayList<>();
        List<Cursor> after = new ArrayList<>();
        for (int p = from.partition(); p < end; p++) {
            byte[] start = p == from.partition() ? from.after() : null;
            PartitionPage part = read.get(p);
            if (part == null || !part.served()) {
                return p == from.partition() ? null : new EntryPage(entries, after, new Cursor(p, start));
            }
            int room = limit - entries.size();
            int taken = Math.min(room, part.keys().size());
            for (int i = 0; i < taken; i++) {
                entries.add(new KeyValue(part.keys().get(i), part.values().get(i)));
                after.add(new Cursor(p, part.keys().get(i)));
            }
            if (taken < part.keys().size() || !part.complete()) {
                byte[] last = taken == 0 ? start : part.keys().get(taken - 1);
                return new EntryPage(entries, after, new Cursor(p, last));
            }
            if (entries.size() == limit) {
                return new EntryPage(entries, after, p + 1 < count ? new Cursor(p + 1, null) : null);
            }
        }
        return new EntryPage(entries, after, end < count ? new Cursor(end, null) : null);
    }

    /**
     * Reads the next live entries of the partitions this member serves among the request's, in its
     * order, until it holds {@code limit} entries or {@link #MAX_PAGE_BYTES}. A partition that lacks keys of
     * the map is not served: its page waits, as a read of these keys does.
     */
    private PageResponse handlePage(PageRequest request) {
        List<PartitionPage> pages = new ArrayList<>();
        if (quorums.refusal(request.map(), true) != null) {
            return new PageResponse(pages); // nothing read: the caller asks again
        }
        String map = request.map();
        int limit = Math.max(1, Math.min(request.limit(), MAX_PAGE));
        int room = limit;
        long bytes = MAX_PAGE_BYTES;
        long now = clock.millis();
        for (PageStart start : request.starts()) {
            int p = start.partition();
            if (p < 0 || p >= partitions.partitionCount()) continue;
            if (!membership.joined() || !partitions.isPrimary(p)) {
                pages.add(new PartitionPage(p, false, false, List.of(), List.of()));
                continue;
            }
            partitions.awaitReady(p);
            PartitionPage page = readPage(map, start, room, bytes, now);
            pages.add(page);
            if (page.served()) {
                room -= page.keys().size();
                for (int i = 0; i < page.keys().size(); i++)
                    bytes -= size(page.keys().get(i), page.values().get(i));
                if (room <= 0 || bytes <= 0 || !page.complete()) break;
            }
        }
        return new PageResponse(pages);
    }

    /**
     * Up to {@code room} entries and {@code bytes}, one at least if there is one, of a partition after
     * {@code start}. Lets go of the partition lock every {@link KeyOrders#STEP} entries, so an entry written
     * meanwhile may be read or not; one that stays is read once, as between two pages.
     */
    private PartitionPage readPage(String map, PageStart start, int room, long bytes, long now) {
        int p = start.partition();
        List<byte[]> keys = new ArrayList<>();
        List<byte[]> values = new ArrayList<>();
        byte[][] after = {start.after()};
        long[] left = {bytes};
        while (true) {
            PartitionPage page = partitions.withLock(p, () -> {
                if (!partitions.serves(p, map) || partitions.lacks(p, map)) {
                    return new PartitionPage(p, false, false, List.of(), List.of());
                }
                primarySince(p, now);
                // one more than the room tells whether the page is the last; not fewer than 100, expired ones are
                // passed over
                int limit = Math.clamp(room - keys.size() + 1, 100, KeyOrders.STEP);
                List<byte[]> next = orders.keysAfter(p, map, after[0], limit, clock.nanos());
                if (next == null) return null;
                for (byte[] key : next) {
                    Versioned v = store.get(p, map, key);
                    if (v != null && !v.removed() && !isExpired(p, map, key, v, now)) {
                        long size = size(key, v.value());
                        if (keys.size() == room || (!keys.isEmpty() && size > left[0])) {
                            return new PartitionPage(p, true, false, keys, values);
                        }
                        keys.add(key);
                        values.add(v.value());
                        left[0] -= size;
                    }
                    after[0] = key;
                }
                if (next.size() == limit) return null;
                orders.drop(p, map);
                return new PartitionPage(p, true, true, keys, values);
            });
            if (page != null) return page;
        }
    }

    private static long size(byte[] key, byte[] value) {
        return (long) key.length + value.length;
    }

    /**
     * Sets each key to its value: {@link #batch} with the value of each key in its slice, so at most
     * {@link Messenger#PIECE_BYTES} of keys and values per member and per round. A key given twice
     * keeps its last value.
     */
    @Override
    public void setAll(Consistency level, String map, List<KeyValue> entries) {
        requireClientWrite(map);
        if (!entries.isEmpty()) waitFor(sets(level, map, entries));
    }

    @Override
    public CompletableFuture<Void> setAllAsync(Consistency level, String map, List<KeyValue> entries) {
        var results = new CompletableFuture<List<KeyResult>>();
        try {
            requireClientWrite(map);
            if (entries.isEmpty()) return CompletableFuture.completedFuture(null);
            advance(sets(level, map, entries), false, results);
        } catch (RuntimeException | Error refused) {
            return CompletableFuture.failedFuture(refused);
        }
        return results.thenApply(written -> null);
    }

    private Batch sets(Consistency level, String map, List<KeyValue> entries) {
        Map<ByteBuffer, KeyValue> distinct = new LinkedHashMap<>();
        for (KeyValue kv : entries) {
            distinct.put(ByteBuffer.wrap(kv.key()), kv);
        }
        return new Batch(
                level, map, new MapOperation.Set(new byte[0], MapOperation.DEFAULT_TTL), slicesOf(distinct.values()));
    }

    private List<Slice> slicesOf(java.util.Collection<KeyValue> entries) {
        Map<Integer, List<KeyValue>> byPartition = new TreeMap<>();
        for (KeyValue kv : entries) {
            byPartition
                    .computeIfAbsent(partitions.partitionOf(kv.key()), p -> new ArrayList<>())
                    .add(kv);
        }
        List<Slice> slices = new ArrayList<>(byPartition.size());
        byPartition.forEach((p, kvs) -> slices.add(new Slice(
                p,
                kvs.stream().map(KeyValue::key).toList(),
                kvs.stream().map(KeyValue::value).toList(),
                false)));
        return slices;
    }

    @Override
    public void clear(String map) {
        requireClientWrite(map);
        if (config.persistent(map) || map.startsWith(LegioConfig.RESERVED_MAP_PREFIX)) {
            scanAll(Scan.Kind.CLEAR, map);
            return;
        }
        // One floor chosen by the primary, even on an empty partition: an older backup or
        // hand-off may still be on its way. Unlike destroy, clear keeps the map's counters.
        awaitJoined(clock.nanos() + config.operationTimeout().toNanos());
        checkDestruction(map);
        if (membership.view().dataMembers().isEmpty()) throw new LegioException(NO_DATA_MEMBER);
        removeObject(map, new byte[0], true);
    }

    /** Maximum partitions in one request to a primary, which confirms their copies in parallel. */
    private static final int DESTROYED_AT_ONCE = 32;

    @Override
    public boolean destroy(String map, byte[] object, boolean spread) {
        requireDestruction(map);
        return removeObject(map, object, spread);
    }

    private boolean removeObject(String map, byte[] object, boolean spread) {
        String call = membership.self().uuid() + "/" + hybridClock.now();
        BitSet left = new BitSet();
        if (spread) left.set(0, partitions.partitionCount());
        else left.set(partitions.partitionOf(object));
        boolean existed = false;
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        while (true) {
            int before = left.cardinality();
            existed |= destroyOnce(call, map, object, left, deadline);
            if (left.isEmpty()) return existed;
            if (clock.nanos() > deadline || !running) {
                throw new UnknownOutcomeException(
                        "The copies of " + left.cardinality()
                                + " partitions did not all confirm the destruction within " + config.operationTimeout()
                                + ": a part of the object may be left. Ask again.",
                        null);
            }
            try {
                // A pause while waiting for the partition must stop this call before any retry.
                if (backFromPause()) throw pausedRefusal();
                if (left.cardinality() == before) sleep(200);
                checkDestruction(map);
            } catch (LegioException refused) {
                throw new UnknownOutcomeException(
                        "A part of the object may be destroyed: " + refused.getMessage(), refused);
            }
        }
    }

    @Override
    public void requireDestruction(String map) {
        requireClientWrite(map);
        Destroy announced = new Destroy("", map, new byte[0], new BitSet());
        askAll(announced, () -> handleDestroy(announced), Destroyed.class, () -> checkDestruction(map));
    }

    private void checkDestruction(String map) {
        requireClientWrite(map);
        if (backFromPause()) throw pausedRefusal();
        quorums.check(map, false);
    }

    /** Asks the primaries of some partitions of {@code left}, and takes out those where the object is destroyed. */
    private boolean destroyOnce(String call, String map, byte[] object, BitSet left, long deadline) {
        PartitionTable table = partitions.table();
        Map<Member, BitSet> asked = new LinkedHashMap<>();
        for (int p = left.nextSetBit(0); p >= 0; p = left.nextSetBit(p + 1)) {
            Member primary = table.primary(p);
            if (primary == null) continue;
            BitSet its = asked.computeIfAbsent(primary, m -> new BitSet());
            if (its.cardinality() < DESTROYED_AT_ONCE) its.set(p);
        }
        // The primary needs a round trip to its backups as well. Allow it in the remaining
        // operation budget, so the last attempt still ends within one callTimeout of the deadline.
        Duration timeout = config.callTimeout();
        long extra = Math.clamp(deadline - clock.nanos(), 0, timeout.toNanos());
        boolean existed = false;
        for (Destroyed done : ask(
                asked,
                its -> new Destroy(call, map, object, its),
                this::handleDestroy,
                Destroyed.class,
                timeout.plusNanos(extra))) {
            left.andNot(done.partitions());
            existed |= done.existed();
        }
        return existed;
    }

    /** The answers of the members that gave one. This member runs {@code local} after sending the others theirs. */
    private <P, Q extends Message, R extends Message> List<R> ask(
            Map<Member, P> asked, Function<P, Q> request, Function<Q, R> local, Class<R> answer, Duration timeout) {
        List<CompletableFuture<Message>> remote = new ArrayList<>();
        asked.forEach((member, part) -> {
            if (!isSelf(member)) remote.add(messenger.request(member.address(), request.apply(part), timeout));
        });
        List<R> answers = new ArrayList<>();
        asked.forEach((member, part) -> {
            if (!isSelf(member)) return;
            try {
                answers.add(local.apply(request.apply(part)));
            } catch (LegioException refused) {
                LOG.log(System.Logger.Level.DEBUG, "Not answered here, the caller asks again", refused);
            }
        });
        for (CompletableFuture<Message> f : remote) {
            try {
                Message response = scheduler.await(f);
                if (answer.isInstance(response)) answers.add(answer.cast(response));
            } catch (ExecutionException silent) {
                LOG.log(System.Logger.Level.DEBUG, "A member did not answer, the caller asks again", silent);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new UnknownOutcomeException("Interrupted while members were asked", e);
            }
        }
        return answers;
    }

    @Override
    public ObjectCounts objects(String map, byte[] object) {
        List<ObjectCount> found = new ArrayList<>();
        BitSet counted = new BitSet();
        Map<Member, byte[]> asked = new LinkedHashMap<>();
        for (Member m : membership.view().dataMembers()) asked.put(m, null);
        while (!asked.isEmpty()) {
            Map<Member, byte[]> next = new LinkedHashMap<>();
            for (Member m : asked.keySet()) {
                var one = Collections.singletonMap(m, asked.get(m));
                for (ObjectList list : ask(
                        one,
                        after -> new ObjectQuery(map, object, after),
                        this::handleObjects,
                        ObjectList.class,
                        config.callTimeout())) {
                    counted.or(list.partitions());
                    found.addAll(list.objects());
                    if (list.more()) next.put(m, list.objects().getLast().object());
                }
            }
            asked = next;
        }
        Map<ByteBuffer, ObjectCount> sums = new TreeMap<>();
        for (ObjectCount c : found) {
            sums.merge(
                    ByteBuffer.wrap(c.object()),
                    c,
                    (a, b) -> new ObjectCount(a.object(), a.entries() + b.entries(), a.bytes() + b.bytes()));
        }
        return new ObjectCounts(counted.cardinality() == partitions.partitionCount(), List.copyOf(sums.values()));
    }

    /** Objects that one answer lists. */
    private static final int OBJECTS_LISTED = 1_000;

    private ObjectList handleObjects(ObjectQuery query) {
        Floors floors = partitions.floors();
        BitSet counted = new BitSet();
        TreeMap<ByteBuffer, long[]> objects = new TreeMap<>();
        for (int p = 0; p < partitions.partitionCount(); p++) {
            int partition = p;
            partitions.withLock(p, () -> {
                if (!partitions.serves(partition, query.map())) return;
                counted.set(partition);
                floors.forEach(partition, query.map(), (object, v) -> {
                    if (v.removed()) return;
                    if (query.object() != null && !Arrays.equals(object, query.object())) return;
                    long[] count = objects.computeIfAbsent(ByteBuffer.wrap(object), o -> new long[2]);
                    count[0]++;
                    count[1] += v.key().length + v.length();
                });
            });
        }
        var after = query.after() == null ? objects : objects.tailMap(ByteBuffer.wrap(query.after()), false);
        List<ObjectCount> listed = after.entrySet().stream()
                .limit(OBJECTS_LISTED)
                .map(e -> new ObjectCount(e.getKey().array(), e.getValue()[0], e.getValue()[1]))
                .toList();
        return new ObjectList(counted, after.size() > listed.size(), listed);
    }

    /**
     * Destroys the object in the partitions of the request that this member serves. The answer names those where
     * every copy knows it: whichever copy takes over, the content is gone. The caller asks for the others again, and
     * where the object is destroyed already, that only sends the destruction to the copies again.
     */
    private Destroyed handleDestroy(Destroy request) {
        String map = request.map();
        requireClientWrite(map);
        quorums.check(map, false);
        if (request.partitions().isEmpty() && !partitions.floors().declared(map)) counters.remove(map);
        Floors floors = partitions.floors();
        byte[] floorKey = Floors.key(map, request.object());
        // The writer of the floor names the call, and tells a repeated one what the first found.
        String heldNothing = request.call() + "/0";
        String heldSomething = request.call() + "/1";
        boolean[] existed = {false};
        Map<Integer, CompletableFuture<Boolean>> confirmed = new HashMap<>();
        request.partitions().stream().forEach(p -> {
            if (p >= partitions.partitionCount()) return;
            partitions.awaitReady(p);
            PartitionTable table = partitions.table();
            Backup backup = partitions.withLock(p, () -> {
                if (backFromPause()
                        || !partitions.serves(p, map)
                        || partitions.departing()
                        || partitions.table() != table) return null;
                requireWritable();
                long now = clock.millis();
                Versioned known = store.get(p, Floors.MAP, floorKey);
                if (known != null
                        && (known.writer().equals(heldSomething)
                                || known.writer().equals(heldNothing))) {
                    existed[0] |= known.writer().equals(heldSomething);
                    return new Backup(Floors.MAP, p, partitions.epoch(p), floorKey, known);
                }
                boolean[] held = {false};
                long[] at = {Math.max(hybridClock.now(), known == null ? 0 : known.timestamp() + 1)};
                floors.forEach(p, map, (object, v) -> {
                    if (!Arrays.equals(object, request.object())) return;
                    at[0] = Math.max(at[0], v.timestamp() + 1);
                    if (v.removed() || isExpired(p, map, v.key(), v.expiry(), v.writeMillis(), now)) return;
                    held[0] = true;
                    if (floors.declared(map)) {
                        Versioned last = store.get(p, map, v.key());
                        publish(counters(map), p, map, EventType.REMOVED, v.key(), last.value(), null);
                    }
                });
                existed[0] |= held[0];
                Versioned floor = new Versioned(null, at[0], held[0] ? heldSomething : heldNothing);
                floors.raise(p, floorKey, floor);
                ownership[p].removals++;
                if (!floors.declared(map)) {
                    partitions.cleared(p, map);
                    events.cleared(p, map);
                }
                return new Backup(Floors.MAP, p, partitions.epoch(p), floorKey, floor);
            });
            if (backup != null) confirmed.put(p, replication.confirm(table.replicas(p), backup));
        });
        // All copies must confirm. Retrying after only half a callTimeout would miss every
        // acknowledgement on a slower but healthy link.
        replication.await(confirmed.values(), config.callTimeout());
        BitSet done = new BitSet();
        confirmed.forEach((p, everywhere) -> done.set(p, everywhere.getNow(false)));
        return new Destroyed(done, existed[0]);
    }

    private List<ScanResult> scanAll(Scan.Kind kind, String map) {
        Scan scan = new Scan(kind, map);
        return askAll(scan, () -> handleScan(scan), ScanResult.class, () -> {
            // not asked again: its caller may have given up
            if (kind == Scan.Kind.CLEAR && backFromPause()) throw pausedRefusal();
            quorums.check(map, kind != Scan.Kind.CLEAR);
        });
    }

    /**
     * Asks every data member, this one through {@code local}; when one does not answer (it may be
     * down and not yet removed), starts over with the current member list until {@code operationTimeout}.
     *
     * @param check runs before each round; throws to give up (the split-brain protection)
     */
    private <R extends Message> List<R> askAll(Message request, Supplier<R> local, Class<R> answer, Runnable check) {
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        while (true) {
            awaitJoined(deadline);
            check.run();
            try {
                return askOnce(request, local, answer);
            } catch (LegioException e) {
                if (clock.nanos() > deadline || !running) {
                    throw e;
                }
                sleep(200);
            }
        }
    }

    private <R extends Message> List<R> askOnce(Message request, Supplier<R> local, Class<R> answer) {
        List<R> results = new ArrayList<>();
        List<CompletableFuture<Message>> remote = new ArrayList<>();
        List<Member> holders = membership.view().dataMembers();
        if (holders.isEmpty()) {
            throw new LegioException(NO_DATA_MEMBER);
        }
        for (Member m : holders) {
            if (isSelf(m)) {
                results.add(local.get());
            } else {
                remote.add(messenger.request(m.address(), request));
            }
        }
        for (CompletableFuture<Message> f : remote) {
            try {
                Message response = scheduler.await(f);
                if (!answer.isInstance(response)) {
                    throw new LegioException("A member could not answer " + request);
                }
                results.add(answer.cast(response));
            } catch (ExecutionException e) {
                throw new LegioException("A member did not answer " + request, e.getCause());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new LegioException("Interrupted", e);
            }
        }
        return results;
    }

    private void awaitJoined(long deadline) {
        while (!membership.joined()) {
            if (clock.nanos() > deadline) {
                throw new LegioException("Not part of a cluster");
            }
            sleep(50);
        }
    }

    // --- owner side ---------------------------------------------------------------------------

    /**
     * The answer as {@code request}'s caller reads it: a caller of a generation that predates
     * {@link Refused} gets a {@link Failure} with the same reason.
     */
    private static Message toCaller(MapRequest request, Message answer) {
        return answer instanceof Refused refused && !request.readsRefused()
                ? new Failure("Write to " + request.map() + " refused: " + refused.reason())
                : answer;
    }

    /** {@link #execute}, with a store that cannot keep the write answering {@link Refused}. */
    private Message serve(
            Consistency level, long issuedAt, Attempt attempt, String map, byte[] key, MapOperation operation) {
        try {
            Message answer = execute(level, issuedAt, attempt, map, key, operation);
            return answer == NO_QUORUM ? new Refused(noQuorumReason(map)) : answer;
        } catch (UncheckedIOException | StoreFullException e) {
            return new Refused(e.getMessage());
        } catch (UnknownOutcomeException e) {
            // A failure would make its caller send a set again, and take the next refusal for the outcome.
            if (level == null && operation instanceof MapOperation.Set) return new Superseded();
            throw e;
        } catch (LegioException e) {
            if (!operation.isRead() && membership.clusterState() == io.fginc.legio.ClusterState.PASSIVE) {
                return new Refused(e.getMessage()); // turned PASSIVE after the caller checked
            }
            throw e;
        }
    }

    /** Why this primary refused an operation for want of members, as the caller reads it in {@link Refused}. */
    private String noQuorumReason(String map) {
        int min = settings(map).minClusterSize();
        Member self = membership.self();
        return "the primary " + self.host() + ":" + self.port() + " sees " + quorums.dataMembers()
                + " data members, the map needs " + min + " (minClusterSize)";
    }

    /**
     * Runs a batch on the partitions this member serves, key after key, each one as a single-key
     * operation; sends back the rest of a partition lost on the way, and the partitions it does not
     * serve. An entry processor is prepared once for the whole batch.
     *
     * <p>The answer leaves well before the caller gives up, and stays small: after {@link
     * #BATCH_SHARE} of {@code callTimeout}, or once its outcomes hold {@link Messenger#PIECE_BYTES},
     * the keys not yet run go back in {@code retry}, from where this member stopped, and the caller
     * sends them again at once.
     *
     * <p>The sets of a partition run in groups of {@link #GROUP_KEYS} at most: each group takes the
     * partition lock once, is made durable once, and is copied to each backup in one message. The
     * backups of all the groups are awaited together at the end, as long as for a single write of the
     * same level. Of the other operations, each key runs on its own; without a level, their backups are
     * awaited at the end too.
     */
    private BatchResponse handleBatch(BatchRequest request) {
        if (!request.operation().isRead()) requireWritable();
        if (quorums.refusal(request.map(), request.operation().isRead()) != null) {
            // nothing applied: the caller retries, and gives up once its own view lacks the members too
            return new BatchResponse(List.of(), request.slices());
        }
        return new BatchRun(request).run();
    }

    /** Sets applied under one lock of their partition at most: what the other callers of the partition wait for. */
    static final int GROUP_KEYS = 1_024;

    /** The sets a batch applied to one partition under one lock, to copy to its backups together. */
    private static final class WriteGroup {
        final List<Backups.Write> writes = new ArrayList<>();
        final List<Dropped> dropped = new ArrayList<>(0);
        List<Member> replicas;
        long epoch;
        int required;

        /** Whether a write for these replicas, at this epoch, goes with the ones already here; the first one decides. */
        boolean joins(List<Member> replicas, long epoch, int required) {
            if (this.replicas == null) {
                this.replicas = replicas;
                this.epoch = epoch;
                this.required = required;
                return true;
            }
            return this.epoch == epoch && this.replicas.equals(replicas);
        }
    }

    /** One {@link #handleBatch}. */
    private final class BatchRun {
        private final BatchRequest request;
        private final Attempt attempt;
        private final Prepared prepared;
        private final List<KeyOutcome> outcomes = new ArrayList<>();
        private final List<Slice> retry = new ArrayList<>();
        private final List<CompletableFuture<?>> backups = new ArrayList<>();
        private final List<Sent> sent = new ArrayList<>();
        private final long stopAt = clock.nanos() + config.callTimeout().toNanos() / BATCH_SHARE;
        // Nobody reads which entries were evicted: one outcome tells the caller that the run goes on.
        private final boolean dropsAll;
        private boolean ran;
        private long answered;

        /** A group on its way to the backups, and where its outcomes are. */
        private record Sent(Replication.Sending sending, int required, int from, int to) {}

        BatchRun(BatchRequest request) {
            this.request = request;
            this.attempt = Attempt.of(request.writer(), request.issuedAt(), request.resentSince());
            this.prepared = prepare(request.operation());
            this.dropsAll = request.operation() instanceof MapOperation.Evict
                    && request.slices().stream().allMatch(Slice::liveOnly);
        }

        BatchResponse run() {
            List<Slice> slices = request.slices();
            for (int s = 0; s < slices.size(); s++) {
                if (!visit(slices.get(s))) {
                    retry.addAll(slices.subList(s + 1, slices.size())); // in a later request
                    break;
                }
            }
            confirm();
            if (ran && outcomes.isEmpty() && dropsAll)
                outcomes.add(new KeyOutcome(new byte[0], KeyOutcome.Status.TRUE, null));
            return new BatchResponse(outcomes, retry);
        }

        /** Time to answer: what is left goes back to the caller. */
        private boolean full() {
            return ran && (clock.nanos() > stopAt || answered >= Messenger.PIECE_BYTES);
        }

        /** Runs the keys of one partition; false when the batch must stop there. */
        private boolean visit(Slice slice) {
            if (full()) {
                retry.add(slice);
                return false;
            }
            int p = slice.partition();
            List<byte[]> keys = slice.keys();
            if (keys == null) {
                keys = membership.joined() && partitions.isPrimary(p) ? liveKeys(request.map(), p) : null;
                if (keys == null) {
                    retry.add(slice);
                    return true;
                }
            }
            boolean grouped = request.operation() instanceof MapOperation.Set
                    && !slice.liveOnly()
                    && storeOf(request.map()) == null;
            Map<ByteBuffer, Loaded> preloaded =
                    slice.liveOnly() ? Map.of() : preload(request.map(), request.operation(), keys);
            int i = 0;
            while (i < keys.size()) {
                if (full()) {
                    retry.add(rest(slice, keys, i));
                    return false;
                }
                int next = grouped ? group(slice, keys, i) : i;
                if (next > i) {
                    i = next;
                    continue;
                }
                byte[] key = keys.get(i);
                ran = true;
                MapOperation operation = operation(slice, i);
                Message answer;
                if (operation == null) {
                    answer = new Refused("values per key come only with a set");
                } else {
                    try {
                        answer = execute(
                                request.level(),
                                request.issuedAt(),
                                attempt,
                                request.map(),
                                key,
                                operation,
                                prepared,
                                slice.liveOnly(),
                                preloaded.get(ByteBuffer.wrap(key)),
                                backups);
                    } catch (UncheckedIOException | UnknownOutcomeException refused) {
                        // the store cannot keep this write (a full block store): not applied, or its message says so
                        answer = new Refused(refused.getMessage());
                    }
                }
                if (elsewhere(answer)) {
                    retry.add(rest(slice, keys, i));
                    return true;
                }
                record(key, answer);
                i++;
            }
            return true;
        }

        /** What the batch runs on the key at {@code i} of the slice; {@code null} when the request makes no sense. */
        private MapOperation operation(Slice slice, int i) {
            MapOperation operation = request.operation();
            if (slice.values() == null) return operation;
            return operation instanceof MapOperation.Set set
                    ? new MapOperation.Set(slice.values().get(i), set.ttl(), set.idle())
                    : null;
        }

        /** Whether the key did not run here: the caller asks again, its primary or a member with quorum. */
        private static boolean elsewhere(Message answer) {
            return answer instanceof MapResponse response && !response.primary() || answer == NO_QUORUM;
        }

        private void record(byte[] key, Message answer) {
            if (answer == SKIPPED || dropsAll && answer instanceof MapResponse) {
                return;
            }
            KeyOutcome.Status status = switch (answer) {
                case MapResponse r -> r.flag() ? KeyOutcome.Status.TRUE : KeyOutcome.Status.FALSE;
                case Unavailable u -> KeyOutcome.Status.UNAVAILABLE;
                case Refused r -> KeyOutcome.Status.UNAVAILABLE;
                default -> KeyOutcome.Status.SUPERSEDED;
            };
            byte[] value = switch (answer) {
                case MapResponse r -> r.value();
                // the reason, which a caller that predates it ignores with the status
                case Refused r -> r.reason().getBytes(StandardCharsets.UTF_8);
                default -> null;
            };
            outcomes.add(new KeyOutcome(key, status, value));
            answered += key.length + (value == null ? 0 : value.length) + OUTCOME_BYTES;
        }

        /**
         * Sets the keys from {@code from} on under one lock and one sync, then sends them to the backups
         * without waiting. Returns the index of the first key not run: one left to {@link #visit}, which
         * runs it alone or sends it back, when it is {@code from}.
         */
        private int group(Slice slice, List<byte[]> keys, int from) {
            String map = request.map();
            int p = slice.partition();
            int to = Math.min(keys.size(), from + GROUP_KEYS);
            List<MapOperation> sets = new ArrayList<>(to - from);
            List<Runnable> indexed = new ArrayList<>();
            WriteGroup group = new WriteGroup();
            int first = outcomes.size();
            int[] next = {from};
            RuntimeException[] stopped = {null};
            partitions.awaitReady(p); // not under the lock
            try {
                for (int i = from; i < to; i++) {
                    MapOperation set = operation(slice, i);
                    sets.add(set);
                    if (indexes != null) indexed.add(indexes.prepareWrite(p, map, keys.get(i), written(set)));
                }
                Runnable writes = () -> {
                    try {
                        while (next[0] < to && !full()) {
                            byte[] key = keys.get(next[0]);
                            Message answer = groupedSet(key, sets.get(next[0] - from), group);
                            if (answer == ALONE || elsewhere(answer)) return;
                            ran = true;
                            record(key, answer);
                            next[0]++;
                        }
                    } catch (RuntimeException e) {
                        stopped[0] = e; // once the writes before it are on their way
                    }
                };
                UncheckedIOException[] unsynced = {null};
                durably(p, null, null, unsynced, () -> {
                    if (!partitions.serves(p, map)) return null;
                    store.inBatch(p, writes);
                    // The same attempt sent again waits for the same changes before its answer.
                    for (Backups.Write w : group.writes) {
                        if (w.receipt() != null) ownership[p].receipts.remember(w.receipt(), w.key(), clock.millis());
                    }
                    return null;
                });
                if (unsynced[0] != null) throw unsynced[0];
            } catch (UncheckedIOException unsynced) {
                // In memory, maybe not on the disk: none is confirmed, and the journal refuses the next ones.
                fail(first, outcomes.size(), unsynced.getMessage() + "; part of the batch may have been applied");
                return next[0];
            } finally {
                indexed.forEach(Runnable::run);
            }
            if (!group.writes.isEmpty()) {
                // as for a single write: without a level, or with AVAILABLE, every copy is wanted
                int wanted = patient() ? group.replicas.size() : group.required;
                var sending = replication.send(group.replicas, new Backups(map, p, group.epoch, group.writes), wanted);
                backups.add(sending.ready());
                sent.add(new Sent(sending, group.required, first, outcomes.size()));
            }
            discard(p, group.epoch, group.dropped);
            if (stopped[0] != null) throw stopped[0];
            return next[0];
        }

        private Message groupedSet(byte[] key, MapOperation set, WriteGroup group) {
            try {
                return execute(
                        request.level(),
                        request.issuedAt(),
                        attempt,
                        request.map(),
                        key,
                        set,
                        prepared,
                        false,
                        null,
                        null,
                        backups,
                        group);
            } catch (UncheckedIOException refused) {
                return new Refused(refused.getMessage()); // the store cannot keep this write: not applied
            }
        }

        private boolean patient() {
            return request.level() == null || request.level() == Consistency.AVAILABLE;
        }

        /** Waits for the backups; the keys of a group that reached too few copies are not confirmed. */
        private void confirm() {
            replication.await(backups, patient() ? backupPatience : null);
            if (request.level() == null) return; // without a level, acknowledgements decide nothing
            for (Sent group : sent) {
                if (group.sending.acknowledged().copies() < group.required) fail(group.from, group.to, null);
            }
        }

        /** The keys that ran among these outcomes are not confirmed, for {@code reason}: {@code null}, too few copies. */
        private void fail(int from, int to, String reason) {
            for (int i = from; i < to; i++) {
                KeyOutcome o = outcomes.get(i);
                if (o.status() != KeyOutcome.Status.TRUE && o.status() != KeyOutcome.Status.FALSE) continue;
                byte[] why = reason == null ? null : reason.getBytes(StandardCharsets.UTF_8);
                outcomes.set(i, new KeyOutcome(o.key(), KeyOutcome.Status.UNAVAILABLE, why));
            }
        }
    }

    /** The keys of {@code slice} from {@code from} on; {@code keys} are those it was run on (all live keys when it named none). */
    private static Slice rest(Slice slice, List<byte[]> keys, int from) {
        return slice.keys() == null
                ? new Slice(slice.partition(), List.copyOf(keys.subList(from, keys.size())), slice.liveOnly())
                : slice.from(from);
    }

    /** A member runs a batch for {@code callTimeout / BATCH_SHARE}, then answers with what is left. */
    static final int BATCH_SHARE = 4;

    /** Encoded bytes of a {@link KeyOutcome} besides its key and value. */
    private static final int OUTCOME_BYTES = 16;

    /**
     * Loads at once, with {@link Store#loadAll}, the keys of a batch slice that memory lacks; empty
     * when the map has no store or the operation needs no current value. {@link MapOperation.Load} may ask
     * for those in memory too. A failed load leaves each key to load on its own.
     */
    private Map<ByteBuffer, Loaded> preload(String map, MapOperation operation, List<byte[]> keys) {
        Store external = storeOf(map);
        if (external == null || !operation.readsStore() || keys.isEmpty()) {
            return Map.of();
        }
        int p = partitions.partitionOf(keys.getFirst());
        long now = clock.millis();
        List<byte[]> missing = new ArrayList<>();
        List<Loaded> seen = new ArrayList<>();
        partitions.withLock(p, () -> {
            if (!partitions.serves(p, map)) return;
            primarySince(p, now);
            for (byte[] key : keys) {
                if (partitions.lacks(p, map, key)) continue; // unknown here: not loaded over it
                Versioned stored = store.get(p, map, key);
                if ((replaces(operation) || stored == null || stored.removed() || isExpired(p, map, key, stored, now))
                        && writeBehind.pending(p, map, key) == null) {
                    missing.add(key);
                    seen.add(new Loaded(stored, ownership[p].removals, null));
                }
            }
        });
        if (missing.isEmpty()) {
            return Map.of();
        }
        List<byte[]> values;
        try {
            values = external.loadAll(missing);
        } catch (Exception | LinkageError e) {
            LOG.log(System.Logger.Level.DEBUG, () -> "MapLoader failed a batch, loading key by key");
            return Map.of();
        }
        Map<ByteBuffer, Loaded> loaded = new HashMap<>();
        for (int i = 0; i < missing.size(); i++) {
            Loaded peeked = seen.get(i);
            loaded.put(ByteBuffer.wrap(missing.get(i)), new Loaded(peeked.seen(), peeked.removals(), values.get(i)));
        }
        return loaded;
    }

    /** The live keys of the map in a partition this member serves, waiting for it to be ready; {@code null} when it does not serve it. */
    private List<byte[]> liveKeys(String map, int p) {
        partitions.awaitReady(p);
        long now = clock.millis();
        return partitions.withLock(p, () -> {
            if (!partitions.serves(p, map) || partitions.lacks(p, map)) {
                return null;
            }
            primarySince(p, now);
            List<byte[]> keys = new ArrayList<>();
            forEachLive(p, map, now, v -> keys.add(v.key()));
            return keys;
        });
    }

    /**
     * What an operation needs besides its arguments, read before the lock.
     *
     * @param processor the code of an entry processor, {@code null} for the other operations or on an error
     * @param error     serialized, what kept the processor from being prepared
     * @param failure   the same, as text
     * @param selection the entries the operation is for, tested under the lock; {@code null} for all
     * @param plan      finds the candidates of the selection in the indexes, {@code null} without index
     * @param refusal   why nothing can run, {@code null} when it can
     */
    record Prepared(
            Processor processor,
            byte[] error,
            String failure,
            Selection selection,
            QueryStore.Plan plan,
            String refusal) {

        static Prepared refused(String reason) {
            return new Prepared(null, null, null, null, null, reason);
        }
    }

    /** The answer for a key skipped because it was absent. */
    private static final MapResponse SKIPPED = new MapResponse(true, null, true);

    /** The decision to skip an absent key. */
    private static final Outcome SKIP = new Outcome(null, null, true);

    /** The decision to refuse: this primary does not see the map's minimum cluster size. */
    private static final Outcome QUORUM_LOST = new Outcome(null, null, false);

    /** {@link #execute}'s answer when this primary does not see the map's minimum cluster size; never sent as is. */
    private static final Refused NO_QUORUM = new Refused("no quorum");

    /** {@link #execute}'s answer for a write that cannot join a {@link WriteGroup}: not run; never sent. */
    private static final Refused ALONE = new Refused("alone");

    private Prepared prepare(MapOperation operation) {
        if (!(operation instanceof MapOperation.Process process)) {
            return null;
        }
        Processors runtime = processors;
        if (runtime == null) {
            return new Prepared(null, null, "no entry processor runtime", null, null, null);
        }
        try {
            return new Prepared(runtime.prepare(process.processor()), null, null, null, null, null);
        } catch (Exception | LinkageError e) {
            return new Prepared(null, runtime.encodeError(e), e.toString(), null, null, null);
        }
    }

    private Message execute(
            Consistency level, long issuedAt, Attempt attempt, String map, byte[] key, MapOperation operation) {
        return execute(level, issuedAt, attempt, map, key, operation, prepare(operation), false, null, null);
    }

    /** Most times an operation loads its key again because the entry changed during the load. */
    static final int LOAD_ATTEMPTS = 5;

    /**
     * Runs one operation as the key's primary, loading the key from the map's external store first
     * when memory has no live value for it (read-through).
     *
     * @param issuedAt    when the caller sent the write ({@link Long#MAX_VALUE}: no date): one that
     *                    arrives {@code callTimeout} late, after a newer version on any copy, is
     *                    {@link Superseded}; late with no backup confirming this primary's epoch, it
     *                    is not served
     * @param attempt     the attempt of a set without a level that its copies record ({@link
     *                    WriteReceipts}), {@code null} for none
     * @param prepared    the code of an entry processor and the entries the operation is for, {@code null}
     *                    for the other operations
     * @param liveOnly    answer {@link #SKIPPED} without running the operation when the key is absent
     * @param preloaded   what a batch already loaded for the key, {@code null} for nothing
     * @param deferred    where to put the backups of a write without a level instead of waiting for
     *                    them, for a batch that waits for all of them at once; {@code null}: wait here
     */
    private Message execute(
            Consistency level,
            long issuedAt,
            Attempt attempt,
            String map,
            byte[] key,
            MapOperation operation,
            Prepared prepared,
            boolean liveOnly,
            Loaded preloaded,
            List<? super CompletableFuture<Void>> deferred) {
        Store external = storeOf(map);
        if (external == null && operation instanceof MapOperation.Load) {
            return new Refused("the map has no MapLoader on its primary");
        }
        boolean loads = external != null && !liveOnly && operation.readsStore();
        Loaded loaded = preloaded;
        Runnable indexed = indexes == null
                ? null
                : indexes.prepareWrite(partitions.partitionOf(key), map, key, written(operation));
        try {
            for (int load = 0; ; load++) {
                if (loads && loaded == null && quorums.refusal(map, operation.isRead()) != null) {
                    return NO_QUORUM; // without quorum, the external store is not even read
                }
                if (loads && loaded == null) {
                    try {
                        loaded = load(external, map, key, replaces(operation));
                    } catch (Exception | LinkageError e) {
                        return new Refused("MapLoader of " + map + " failed: " + e);
                    }
                }
                Message answer = execute(
                        level, issuedAt, attempt, map, key, operation, prepared, liveOnly, external, loaded, deferred,
                        null);
                if (answer != RELOAD) {
                    return answer;
                }
                if (load >= LOAD_ATTEMPTS) {
                    return new Refused("The entry of " + map + " kept changing while it was being loaded");
                }
                loaded = null;
            }
        } finally {
            if (indexed != null) indexed.run();
        }
    }

    /** Whether {@code operation} loads a key that memory holds already. */
    private static boolean replaces(MapOperation operation) {
        return operation instanceof MapOperation.Load load && load.replace();
    }

    /** The value bytes {@code operation} stores as they are, {@code null} when it computes them or writes none. */
    private static byte[] written(MapOperation operation) {
        return switch (operation) {
            case MapOperation.Put put -> put.value();
            case MapOperation.PutIfAbsent put -> put.value();
            case MapOperation.Set set -> set.value();
            case MapOperation.Replace replace -> replace.value();
            case MapOperation.ReplaceIf replace -> replace.value();
            case MapOperation.Transient memoryOnly -> written(memoryOnly.write());
            default -> null;
        };
    }

    /**
     * What the external store gave for a key, and the memory it was loaded for: the entry seen (or
     * {@code null}) and the partition's count of entries dropped without a trace, so that a load is
     * only used when nothing changed in between.
     */
    private record Loaded(Versioned seen, long removals, byte[] value) {

        boolean matches(Versioned stored, long currentRemovals) {
            return removals == currentRemovals
                    && (seen == null
                            ? stored == null
                            : stored != null
                                    && stored.timestamp() == seen.timestamp()
                                    && stored.writer().equals(seen.writer())
                                    && stored.removed() == seen.removed());
        }
    }

    /** Whether two copies hold the same version of the entry, both absent included. */
    private static boolean sameCopy(Versioned a, Versioned b) {
        if (a == null || b == null) {
            return a == b;
        }
        return a.timestamp() == b.timestamp()
                && a.writer().equals(b.writer())
                && a.removed() == b.removed()
                && Arrays.equals(a.value(), b.value());
    }

    /** The answer asking to load the key again: it changed while it was loaded. */
    private static final Message RELOAD = new Refused("reload");

    /** Refusal of an operation, decided under the lock. */
    private static final Outcome REFUSE = new Outcome(null, null, false);

    /** Asks to load again, decided under the lock. */
    private static final Outcome LOAD_AGAIN = new Outcome(null, null, false);

    /**
     * Loads the key from {@code external} when memory has no live value for it and no write-behind
     * write pending; {@code null} when no load is needed (or this member does not serve the key).
     * With {@code replace}, also when memory has a value. Calls the store outside the partition lock.
     */
    private Loaded load(Store external, String map, byte[] key, boolean replace) throws Exception {
        int p = partitions.partitionOf(key);
        long now = clock.millis();
        Loaded seen = partitions.withLock(p, () -> {
            if (!partitions.serves(p, map) || partitions.lacks(p, map, key)) return null;
            primarySince(p, now);
            Versioned stored = store.get(p, map, key);
            if (!replace && stored != null && !stored.removed() && !isExpired(p, map, key, stored, now)) return null;
            if (writeBehind.pending(p, map, key) != null) return null;
            return new Loaded(stored, ownership[p].removals, null);
        });
        return seen == null ? null : new Loaded(seen.seen(), seen.removals(), external.load(key));
    }

    /** Copies {@link Consistency#AVAILABLE} asks for: all existing copies unless the storage policy sets a minimum. */
    private int availableCopies(String map, int existing) {
        int required = minimumCopies.applyAsInt(map);
        return required > 0 ? required : existing;
    }

    /**
     * One attempt of {@link #execute}: {@link #RELOAD} when the loaded value no longer applies.
     *
     * @param group where to put the copies of a set and its receipt, for a batch that holds the partition lock and
     *              sends them itself: nothing here then waits for another member. {@code null} otherwise
     */
    private Message execute(
            Consistency level,
            long issuedAt,
            Attempt attempt,
            String map,
            byte[] key,
            MapOperation operation,
            Prepared prepared,
            boolean liveOnly,
            Store external,
            Loaded loaded,
            List<? super CompletableFuture<Void>> deferred,
            WriteGroup group) {
        int p = partitions.partitionOf(key);
        if (!membership.joined() || !partitions.isPrimary(p)) {
            return MapResponse.NOT_PRIMARY;
        }
        // Back from a long stop, its view may be stale: the caller asks again, its next primary by then.
        if ((!operation.isRead() || external != null) && backFromPause()) return MapResponse.NOT_PRIMARY;
        boolean batched = deferred != null; // only a batch gathers the backups of its keys
        // Refused before waiting for the partition, as a batch, a page or a scan is: the refusal depends
        // on this member's view only, and a sync with a member just cut away can last as long as the
        // caller waits. The check under the lock below still covers a view that changes meanwhile.
        if (!operation.isRead()) requireWritable();
        if (quorums.refusal(map, operation.isRead()) != null) {
            return NO_QUORUM;
        }
        partitions.awaitReady(p);
        PartitionTable table = partitions.table();
        Restart restart = partitions.restart();
        if (restart != null && restart.open() && restart.lost().contains(p) && !restart.allows(map, p)) {
            return new Refused(lostReason(map, p, restart));
        }
        if (!partitions.serves(p, map)) return MapResponse.NOT_PRIMARY;
        List<Member> replicas = table.replicas(p);
        if (replicas.isEmpty() || !isSelf(replicas.getFirst())) return MapResponse.NOT_PRIMARY;
        int required = level == null
                ? 1
                : level == Consistency.AVAILABLE
                        ? availableCopies(map, replicas.size())
                        : level.required(config.backupCount() + 1);
        if (replicas.size() < required) return new Unavailable(required, replicas.size(), false, "");
        if (operation instanceof MapOperation.Process && prepared.processor() == null) {
            return new MapResponse(true, prepared.error(), false); // a null error: no runtime installed here
        }
        long observedEpoch = partitions.epoch(p);
        // A write that arrives callTimeout late may come from a queue this member read only after a
        // pause, while the others declared it dead and a backup, now primary, took newer writes. Its
        // own copy cannot tell: it first asks its backups, which answer only at its epoch, and give
        // their version. No backup confirming the epoch: the attempt is not served, and a caller
        // still waiting (clocks apart by callTimeout) asks again; a newer version on a backup: it is
        // merged below, and the attempt is superseded. One round trip, for late writes only.
        boolean late = !operation.isRead()
                && issuedAt != Long.MAX_VALUE
                && replicas.size() > 1
                && clock.millis() - HybridClock.physicalMillis(issuedAt)
                        >= config.callTimeout().toMillis();
        if (group != null && (late || !group.joins(replicas, observedEpoch, required))) return ALONE;
        // Reconcile before evaluating predicates and previous values. Blind sets only need W.
        boolean reconcile = late || (required > 1 && !(operation instanceof MapOperation.Set));
        List<Observed> replies = reconcile
                ? replication.read(replicas, new Probe(p, observedEpoch, map, key), Math.max(required, 2))
                : List.of();
        if (reconcile && replies.size() + 1 < required) return new Unavailable(required, replies.size() + 1, false, "");
        if (late && replies.isEmpty()) return MapResponse.NOT_PRIMARY;
        /*
         * repair: a version to copy to the backups without waiting (reconciled, or loaded);
         * queued: the write-behind entry to copy with the write; refusal: why the store refused.
         */
        record Decision(
                Outcome outcome,
                Versioned repair,
                EventStamp event,
                Versioned queued,
                String refusal,
                WriteReceipt receipt) {
            Decision(Outcome outcome, Versioned repair, EventStamp event) {
                this(outcome, repair, event, null, null, null);
            }

            Decision(Outcome outcome, Versioned repair, EventStamp event, Versioned queued, String refusal) {
                this(outcome, repair, event, queued, refusal, null);
            }
        }

        MapConfig mapConfig = settings(map);
        MapStoreConfig storeConfig = external == null ? null : mapConfig.store();
        boolean loads = external != null && !liveOnly && operation.readsStore();
        boolean writeThrough = storeConfig != null && storeConfig.writes() && !storeConfig.writeBehind();
        boolean queues = storeConfig != null && storeConfig.writeBehind();
        MapCounters count = counters(map);
        List<Dropped> dropped = new ArrayList<>(0);
        long[] remaining = operation instanceof MapOperation.Get ? new long[1] : null;
        long[] servedEpoch = {0};
        WriteReceipt[] receipt = {null};
        Versioned[] queued = {null};
        UncheckedIOException[] unsynced = {null};
        Decision decision = durably(p, map, key, unsynced, () -> {
            // The member may have stopped while waiting for the partition or probing replicas.
            if ((!operation.isRead() || external != null) && backFromPause()) return null;
            if (!operation.isRead()) requireWritable();
            if (!partitions.serves(p, map) || partitions.table() != table || partitions.epoch(p) != observedEpoch) {
                return null; // no longer primary, or still syncing: the caller asks again
            }
            if (!operation.isRead() && partitions.departing()) {
                return null; // its copy is handed over already: the caller asks again, the next owner by then
            }
            // A key this copy could not store (store full) is unknown here: only a write that does not
            // depend on the value before it is served; the others wait until it is pulled again.
            boolean lacked = partitions.lacks(p, map, key);
            boolean selects = prepared != null && prepared.selection() != null;
            if (lacked
                    && (selects
                            || !(operation instanceof MapOperation.Set)
                                    && !(operation instanceof MapOperation.Delete))) {
                return null;
            }
            servedEpoch[0] = partitions.lastEvent(p, map).mark().epoch();
            if (quorums.refusal(map, operation.isRead()) != null) {
                return new Decision(QUORUM_LOST, null, EventStamp.NONE);
            }
            long now = clock.millis();
            primarySince(p, now);
            ownership[p].operations++;
            Versioned stored = store.get(p, map, key);
            Versioned original = stored;
            long floor = partitions.floors().of(p, map, key);
            Versioned repair = null;
            if (lacked) {
                // nothing reconciled into a copy that cannot hold it: the write supersedes every copy
            } else if (!replies.isEmpty() && conflicts.resolves(map)) {
                Versioned winner = stored;
                for (Observed reply : replies) {
                    if (reply.value() != null && !PartitionService.expiresHere(winner, reply.value(), now)) {
                        winner = conflicts.resolve(p, map, key, winner, reply.value());
                    }
                }
                if (winner != stored) {
                    store.put(p, map, key, winner);
                    events.rewritten(p);
                }
                for (Observed reply : replies) {
                    if (!sameCopy(winner, reply.value())) {
                        repair = winner;
                    }
                }
                stored = winner;
            } else if (!replies.isEmpty()) {
                Versioned winner = stored;
                boolean different = false;
                for (Observed reply : replies) {
                    Versioned other = reply.value();
                    if (PartitionService.expiresHere(winner, other, now)) {
                        different = true;
                        continue;
                    }
                    if (other == null || partitions.floors().cover(p, map, key, other)) {
                        different |= winner != null;
                        continue;
                    }
                    if (winner == null
                            || other.supersedes(winner)
                            || (other.removed() && !winner.removed() && !winner.supersedes(other))) {
                        winner = other;
                        different = true;
                    } else if (winner.supersedes(other) || winner.removed() != other.removed()) different = true;
                }
                if (winner != stored) {
                    store.put(p, map, key, winner);
                    events.rewritten(p);
                }
                stored = winner;
                if (different) repair = winner;
            }
            // A batch names each key: its primary may have run part of the attempt.
            byte[] named = attempt != null && batched ? key : null;
            if (attempt != null) {
                Lookup known = ownership[p].receipts.lookup(attempt, named);
                if (known instanceof Applied applied) {
                    // applied already, maybe replaced since: answer as then, write nothing
                    return new Decision(new Outcome(null, null, applied.flag()), repair, EventStamp.NONE);
                }
                if (known == Lookup.UNKNOWN) return new Decision(null, null, EventStamp.NONE);
            }
            if (stored != null
                    && stored.timestamp() > issuedAt
                    && now - HybridClock.physicalMillis(issuedAt)
                            >= config.callTimeout().toMillis()) return new Decision(null, null, EventStamp.NONE);
            boolean expired = stored != null && !stored.removed() && isExpired(p, map, key, stored, now);
            Versioned current = expired ? stored.asRemoved() : stored;
            // The clock is normally past the stored entry already; it is not when the entry's writer
            // had a clock beyond the maximum drift, and a write must still supersede the entry.
            if (liveOnly && (current == null || current.removed())) {
                return new Decision(SKIP, repair, EventStamp.NONE);
            }
            if (selects) {
                try {
                    if (!prepared.selection().test(key, current.value())) {
                        return new Decision(SKIP, repair, EventStamp.NONE);
                    }
                } catch (Exception | LinkageError e) {
                    return new Decision(Outcome.read(selections.encodeError(e), false), repair, EventStamp.NONE);
                }
            }
            Versioned base = stored;
            Versioned fetched = null;
            Versioned reloaded = null;
            boolean absent = current == null || current.removed();
            if (loads && (absent || replaces(operation))) {
                // read-through: a pending write-behind value is the current one, else the store's
                WriteBehind.Pending pending = writeBehind.pending(p, map, key);
                byte[] value;
                if (pending != null) {
                    value = pending.value();
                } else if (loaded != null && loaded.matches(original, ownership[p].removals)) {
                    value = loaded.value();
                } else {
                    return new Decision(LOAD_AGAIN, null, EventStamp.NONE);
                }
                if (value != null) {
                    String refusal = sizeRefusal(key, value);
                    if (refusal != null) return new Decision(REFUSE, null, EventStamp.NONE, null, refusal);
                    long at = Math.max(hybridClock.now(), Math.max(floor, stored == null ? 0 : stored.timestamp()) + 1);
                    fetched = new Stamp(
                                    at,
                                    membership.self().uuid(),
                                    millis(mapConfig.timeToLive()),
                                    millis(mapConfig.maxIdle()))
                            .version(value);
                    if (absent) {
                        current = fetched;
                        base = fetched;
                    } else {
                        // written over the value in memory, unless it is that one already
                        boolean same = Arrays.equals(value, current.value()) && !StoreMarks.isTransient(current);
                        reloaded = same ? null : fetched;
                        fetched = null;
                    }
                }
            }
            long timestamp = Math.max(hybridClock.now(), Math.max(floor, base == null ? 0 : base.timestamp()) + 1);
            String writer = membership.self().uuid();
            if (partitions.floors().declared(map)) {
                boolean continues = base != null && !base.removed();
                writer = Floors.writer(writer, continues ? Floors.incarnation(base.writer()) : floor);
            }
            Stamp stamp = new Stamp(timestamp, writer, millis(mapConfig.timeToLive()), millis(mapConfig.maxIdle()));
            if (operation instanceof MapOperation.Extension extension
                    && !map.startsWith(extension.service().dataPrefix()))
                throw new LegioException("Command outside service namespace");
            Outcome result;
            if (operation instanceof MapOperation.Process process) {
                result = process.run(key, current, stamp, prepared.processor(), processors);
                count.processed.increment();
            } else if (operation instanceof MapOperation.Extension extension) {
                result = extension.run(current, stamp, observedEpoch);
            } else {
                result = operation.apply(current, stamp);
            }
            if (reloaded != null) result = new Outcome(reloaded, null, true);
            if (queues && result.written() != null) {
                result = new Outcome(
                        StoreMarks.mark(operation, current, result.written()), result.value(), result.flag());
            }
            if (lacked && operation instanceof MapOperation.Delete && result.written() == null) {
                // the key may live on the other copies: the removal marker supersedes them
                boolean present = replies.stream()
                        .anyMatch(r -> r.value() != null && !r.value().removed());
                Versioned marker = stamp.version(null);
                result = new Outcome(queues ? StoreMarks.mark(operation, current, marker) : marker, null, present);
            }
            Versioned written = result.written();
            if (written != null) {
                String refusal = sizeRefusal(key, written.value());
                if (refusal != null) return new Decision(REFUSE, null, EventStamp.NONE, null, refusal);
            }
            if (written != null && writeThrough && operation.reachesStore()) {
                // before anything changes in memory: a failure leaves the map as it was
                try {
                    if (written.removed()) {
                        external.delete(key);
                    } else {
                        external.store(key, written.value());
                    }
                } catch (Exception | LinkageError e) {
                    return new Decision(REFUSE, null, EventStamp.NONE, null, "MapStore of " + map + " failed: " + e);
                }
            }
            if (expired) {
                count.expirations.increment();
                EventStamp expiry = publish(count, p, map, EventType.EXPIRED, key, stored.value(), null);
                if (written == null && fetched == null) {
                    store.put(p, map, key, current);
                    if (reconcile) repair = current;
                    dropped.add(Dropped.of(map, key, stored, true, expiry));
                }
            }
            if (written == null && fetched != null) {
                store.put(p, map, key, fetched); // a load is no change: no event, not written back
                repair = fetched;
            }
            if (written != null) {
                // Before the event: a write the store cannot keep publishes nothing.
                String refusal = queues && operation.reachesStore()
                        ? writeBehind.keep(
                                p,
                                map,
                                key,
                                written,
                                now,
                                () -> keep(p, map, key, written, mapConfig, now, count, dropped),
                                entry -> queued[0] = entry)
                        : keep(p, map, key, written, mapConfig, now, count, dropped);
                if (refusal != null) {
                    return new Decision(REFUSE, null, EventStamp.NONE, null, refusal);
                }
                if (attempt != null) {
                    receipt[0] = attempt.receipt(batched, result.flag());
                    if (group == null) ownership[p].receipts.remember(receipt[0], named, now);
                }
                if (lacked) {
                    partitions.known(p, map, key);
                }
            }
            EventStamp event = EventStamp.NONE;
            if (written != null && !operation.changesValue()) {
                if (sooner(written.expiry(), current.expiry())) events.sooner(p, map, key);
            } else if (written != null) {
                byte[] before = current == null ? null : current.value();
                if (!written.removed()) {
                    var type = before == null ? EventType.ADDED : EventType.UPDATED;
                    byte[] after = written.value();
                    if (operation instanceof MapOperation.Extension extension && events.listened(map, key)) {
                        var change = extension.command().change(before, after);
                        before = change.before();
                        after = change.after();
                    }
                    event = publish(count, p, map, type, key, before, after);
                } else if (before != null) {
                    EventType type = operation instanceof MapOperation.Evict ? EventType.EVICTED : EventType.REMOVED;
                    event = publish(count, p, map, type, key, before, null);
                }
            }
            if (fetched != null && (written == null || !operation.changesValue())) {
                events.fetched(p, map, key, fetched.value());
            }
            if (operation.isRead()) {
                if (result.flag()) {
                    count.hits.increment();
                    store.touch(p, map, key, now);
                    if (remaining != null) remaining[0] = cacheMillis(current.expiry(), now);
                } else {
                    count.misses.increment();
                }
            } else if (operation instanceof MapOperation.Evict) {
                if (written != null) count.evictions.increment();
            } else if (written != null && reloaded == null && operation.changesValue()) {
                (written.removed() ? count.removals : count.puts).increment();
            }
            if (written != null && !written.removed() && mapConfig.maxSize() > 0) {
                try {
                    evict(p, map, key, mapConfig, partitionLimit(mapConfig), now, count, dropped);
                    if (nearMemoryLimit(map)) {
                        evict(p, map, key, mapConfig, store.liveCount(p, map) - MEMORY_EVICTIONS, now, count, dropped);
                    }
                } catch (UncheckedIOException e) {
                    // The write is kept and published: a disk that cannot forget another entry does not refuse it.
                    LOG.log(System.Logger.Level.DEBUG, () -> "Eviction left to the next write: " + e.getMessage());
                }
            }
            return new Decision(result, repair, event, queued[0], null, receipt[0]);
        });
        if (decision == null) return MapResponse.NOT_PRIMARY;
        Outcome outcome = decision.outcome();
        if (outcome == null) return new Superseded();
        if (outcome == QUORUM_LOST) return NO_QUORUM;
        if (outcome == LOAD_AGAIN) return RELOAD;
        if (outcome == REFUSE) {
            if (group != null) group.dropped.addAll(dropped);
            else discard(p, observedEpoch, dropped); // entries evicted to make room before the store refused
            return new Refused(decision.refusal());
        }
        if (unsynced[0] != null) {
            // What the answer tells is in memory only, and a restart of this member may bring back what was before.
            if (operation.isRead()) throw unsynced[0];
            throw new UnknownOutcomeException(map, operation.label(), unsynced[0]);
        }
        if (outcome == SKIP) {
            if (decision.repair() != null) {
                replication.repair(replicas, new Backup(map, p, observedEpoch, key, decision.repair()), replies);
            }
            discard(p, observedEpoch, dropped);
            return SKIPPED;
        }
        if (operation.isRead() || outcome.written() != null) keyMeter.primary(map, key, outcome.written() != null);
        Replication.Acknowledged acknowledged = null;
        if (group != null) {
            if (outcome.written() != null) {
                group.writes.add(new Backups.Write(key, outcome.written(), decision.event(), decision.receipt()));
            }
            group.dropped.addAll(dropped);
            dropped.clear();
        } else if (outcome.written() != null) {
            Backup backup =
                    new Backup(map, p, observedEpoch, key, outcome.written(), decision.event(), decision.receipt());
            // Without a level, wait for every backup, but answer well before the caller gives up:
            // a backup that is frozen or slow gets the write later, from a hint.
            boolean patient = level == null || level == Consistency.AVAILABLE;
            int wanted = patient ? replicas.size() : required;
            Duration patience = patient && replicas.size() > 1 ? backupPatience : null;
            List<Backup> backups = decision.queued() == null
                    ? List.of(backup)
                    : List.of(backup, new Backup(WriteBehind.queueOf(map), p, observedEpoch, key, decision.queued()));
            if (level == null && deferred != null) {
                deferred.add(replication.send(replicas, backups)); // without a level, acknowledgements decide nothing
            } else {
                acknowledged = replication.write(replicas, backups, wanted, patience);
            }
        } else if (decision.repair() != null) {
            replication.repair(replicas, new Backup(map, p, observedEpoch, key, decision.repair()), replies);
        }
        discard(p, observedEpoch, dropped);
        if (level != null && acknowledged != null && acknowledged.copies() < required)
            return new Unavailable(required, acknowledged.copies(), true, acknowledged.refusal());
        return new MapResponse(
                true, outcome.value(), outcome.flag(), servedEpoch[0], remaining == null ? 0 : remaining[0]);
    }

    /**
     * Runs {@code action} under the lock of the partition, for an answer about {@code key} ({@code null}: about
     * several). When the journal syncs each change, waits then, without the lock, until what the answer tells is on
     * the disk: the changes of {@code action}, or the last one of the key. Nothing may leave before, neither the
     * answer nor the copies for the backups.
     *
     * @param unsynced receives why the disk did not keep it, the change being in memory; left alone otherwise
     */
    private <T> T durably(int p, String map, byte[] key, UncheckedIOException[] unsynced, Supplier<T> action) {
        if (!syncsEachWrite) return partitions.withLock(p, action);
        List<T> result = new ArrayList<>(1);
        CompletableFuture<Void> sync =
                partitions.withLock(p, () -> store.inGroup(p, map, key, () -> result.add(action.get())));
        if (sync == null) return result.getFirst();
        boolean interrupted = false;
        while (true) {
            try {
                scheduler.await(sync);
                break;
            } catch (InterruptedException e) {
                interrupted = true; // the change is made: its outcome comes with the sync
            } catch (ExecutionException e) {
                unsynced[0] = e.getCause() instanceof UncheckedIOException lost
                        ? lost
                        : new UncheckedIOException(new IOException(e.getCause()));
                break;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
        return result.getFirst();
    }

    /** Whether the time to live of {@code next} ends before that of {@code previous}. */
    private static boolean sooner(Expiry next, Expiry previous) {
        return next.expiresAtMillis() != 0
                && (previous.expiresAtMillis() == 0 || next.expiresAtMillis() < previous.expiresAtMillis());
    }

    /** A get just touched the entry. A local cache hit will not touch it again on the primary. */
    private static long cacheMillis(Expiry expiry, long now) {
        long ttl = expiry.expiresAtMillis() == 0 ? Long.MAX_VALUE : expiry.expiresAtMillis() - now;
        return expiry.maxIdleMillis() == 0 ? ttl : Math.min(ttl, expiry.maxIdleMillis());
    }

    /**
     * Whether a live entry is expired at {@code now}. Max idle counts from the latest of: the last
     * read served here, the write, the moment this member became primary. Caller holds the lock.
     */
    private boolean isExpired(int p, String map, byte[] key, Versioned entry, long now) {
        return isExpired(p, map, key, entry.expiry(), entry.writeMillis(), now);
    }

    private boolean isExpired(int p, String map, byte[] key, Expiry expiry, long writeMillis, long now) {
        if (expiry.none()) {
            return false;
        }
        if (expiry.ttlExpired(now)) {
            return true;
        }
        if (expiry.maxIdleMillis() == 0) {
            return false;
        }
        long lastAccess = Math.max(lastAccess(p, map, key, writeMillis).lastAccessMillis(), ownership[p].primarySince);
        return expiry.expired(now, lastAccess);
    }

    /** The entry's access record as eviction and max idle see it: never before its write. Caller holds the lock. */
    private EntryAccess lastAccess(int p, String map, byte[] key, Versioned entry) {
        return lastAccess(p, map, key, entry.writeMillis());
    }

    private EntryAccess lastAccess(int p, String map, byte[] key, long writeMillis) {
        EntryAccess recorded = store.access(p, map, key);
        return new EntryAccess(Math.max(recorded.lastAccessMillis(), writeMillis), recorded.hits());
    }

    /**
     * Brings the partition's ownership up to date and returns since when this member is its
     * primary. Called on every operation and every second by {@link #expire()}: a primary role
     * lost and regained between two calls goes unnoticed. Caller holds the lock.
     */
    private long primarySince(int p, long now) {
        Ownership o = ownership[p];
        PartitionTable table = partitions.table();
        if (o.table != table) {
            boolean primary = isSelf(table.primary(p));
            if (primary && !o.primary) {
                o.primarySince = now;
            }
            o.primary = primary;
            o.table = table;
        }
        return o.primarySince;
    }

    /**
     * Whether {@code map} is kept off-heap and the native memory of this member is past 7/8 of its
     * limit: each write to a map with a maximum size then evicts {@link #MEMORY_EVICTIONS} entries of
     * the map in its partition, more than it adds. Writes spread over the partitions, so every
     * partition gives back a little before the limit is reached, rather than the one written to at
     * the limit giving everything.
     */
    private boolean nearMemoryLimit(String map) {
        MemberInfo.OffHeap memory = offHeap.get();
        return memory.present()
                && memory.maxBytes() != Long.MAX_VALUE
                && memory.reservedBytes() > memory.maxBytes() - memory.maxBytes() / 8
                && config.offHeap(map);
    }

    /**
     * Largest entry, key and value, a map keeps: half of {@link Messenger#maxItemBytes()}, so that its
     * copies, events (old and new value) and transfers fit in one message.
     */
    private int maxEntryBytes() {
        return messenger.maxItemBytes() / 2;
    }

    /** Check reads from the external store and writes before any write-through or local change. */
    private String sizeRefusal(byte[] key, byte[] value) {
        long bytes = (long) key.length + (value == null ? 0 : value.length);
        int limit = maxEntryBytes();
        if (bytes <= limit) return null;
        return "an entry of " + bytes + " bytes (key and value) is larger than an entry may be, " + limit
                + " bytes: half of what a message between members carries, so that an event can hold its"
                + " old and new value (maxMessageBytes, LEGIO_MAX_MESSAGE_BYTES, on every member)";
    }

    /**
     * Stores the primary's size-checked write; {@code null} when done, else why the store refused it. A store
     * at its memory limit ({@link StoreFullException}, off-heap maps) gets room from the map's own
     * entries in the partition when the map has a maximum size: an eighth of them at a time, chosen
     * as {@link #evict} chooses, until the write fits or only the entry written is left. The other
     * partitions keep theirs: at the limit, the partition written to pays. Caller holds the lock.
     */
    private String keep(
            int p,
            String map,
            byte[] key,
            Versioned written,
            MapConfig mapConfig,
            long now,
            MapCounters count,
            List<Dropped> dropped) {
        int previous = Integer.MAX_VALUE;
        while (true) {
            try {
                store.put(p, map, key, written);
                return null;
            } catch (StoreFullException e) {
                int live = store.liveCount(p, map);
                if (mapConfig.maxSize() == 0) {
                    return e.getMessage() + "; give " + map + " a maxSize to evict its entries instead, or raise"
                            + " LEGIO_OFFHEAP_MAX_BYTES";
                }
                if (live <= 1 || live >= previous) {
                    return e.getMessage() + "; the entries of " + map + " in this partition are evicted already:"
                            + " raise LEGIO_OFFHEAP_MAX_BYTES or lower the maxSize of the maps kept off-heap";
                }
                previous = live;
                evict(p, map, key, mapConfig, live - Math.max(1, live / 8), now, count, dropped);
            }
        }
    }

    /** Share of a bounded map per primary partition, at least one entry. */
    private int partitionLimit(MapConfig mapConfig) {
        return Math.max(1, mapConfig.maxSize() / Math.max(1, ownedPartitions()));
    }

    /**
     * After a takeover even a partition that stayed here may have a smaller share. Enforce it
     * during the sweep without waiting for another write. Charge a full sample per eviction and
     * leave room for expiry to progress. Caller holds the lock.
     */
    private int trim(int p, String map, int limit, long now, List<Dropped> dropped) {
        if (!boundedMaps || !ownership[p].primary || limit <= EVICTION_SAMPLE) return 0;
        MapConfig mapConfig = settings(map);
        if (mapConfig.maxSize() == 0 || !partitions.serves(p, map) || partitions.departing()) return 0;
        int live = store.liveCount(p, map);
        int excess = live - partitionLimit(mapConfig);
        if (excess <= 0) return 0;
        int victims = Math.min(excess, (limit - 1) / EVICTION_SAMPLE);
        evict(p, map, null, mapConfig, live - victims, now, counters(map), dropped);
        return victims * EVICTION_SAMPLE;
    }

    /**
     * Evicts sampled entries until the map has at most {@code limit} live entries in the partition.
     * An expired entry sampled goes first, as an expiration. The entry just written, if any, is spared.
     * Caller holds the lock.
     */
    private void evict(
            int p,
            String map,
            byte[] written,
            MapConfig mapConfig,
            int limit,
            long now,
            MapCounters count,
            List<Dropped> dropped) {
        while (store.liveCount(p, map) > limit) {
            StoredEntry victim = null;
            EntryAccess victimAccess = null;
            boolean expired = false;
            for (StoredEntry e : store.sample(p, map, EVICTION_SAMPLE, ownership[p].random)) {
                if (Arrays.equals(e.key(), written)) {
                    continue;
                }
                if (isExpired(p, map, e.key(), e.value(), now)) {
                    victim = e;
                    expired = true;
                    break;
                }
                EntryAccess access = lastAccess(p, map, e.key(), e.value());
                if (victim == null || mapConfig.evictionPolicy().compare(access, victimAccess) < 0) {
                    victim = e;
                    victimAccess = access;
                }
            }
            if (victim == null) {
                return;
            }
            EventStamp event;
            if (expired) {
                store.put(p, map, victim.key(), victim.value().asRemoved());
                count.expirations.increment();
                event = publish(
                        count,
                        p,
                        map,
                        EventType.EXPIRED,
                        victim.key(),
                        victim.value().value(),
                        null);
            } else {
                store.remove(p, map, victim.key());
                ownership[p].removals++;
                count.evictions.increment();
                event = publish(
                        count,
                        p,
                        map,
                        EventType.EVICTED,
                        victim.key(),
                        victim.value().value(),
                        null);
            }
            dropped.add(Dropped.of(map, victim.key(), victim.value(), expired, event));
        }
    }

    /** Partitions this member is primary for, cached per partition table. */
    private int ownedPartitions() {
        PartitionTable table = partitions.table();
        OwnedCount owned = ownedCount;
        if (owned.table() != table) {
            int n = 0;
            for (int p = 0; p < table.partitionCount(); p++) {
                if (isSelf(table.primary(p))) {
                    n++;
                }
            }
            owned = new OwnedCount(table, n);
            ownedCount = owned;
        }
        return owned.count();
    }

    /** Tells the backups about dropped entries, without waiting: a backup that misses it purges an expired entry later, and keeps an evicted one until it becomes primary. */
    private void discard(int p, long epoch, List<Dropped> dropped) {
        if (dropped.isEmpty()) {
            return;
        }
        List<Member> replicas = partitions.table().replicas(p);
        Discard discard = new Discard(p, epoch, List.copyOf(dropped));
        for (Member m : replicas) {
            if (!isSelf(m)) {
                messenger.send(m.address(), discard);
            }
        }
    }

    private Message handleDiscard(Discard discard) {
        int p = discard.partition();
        partitions.withLock(p, () -> {
            if (!partitions.acceptsFrom(p, discard.epoch())) {
                return;
            }
            boolean[] changed = {false};
            long tombstoneLimit = clock.millis() - config.tombstoneTtl().toMillis();
            store.inBatch(p, () -> {
                for (Dropped d : discard.entries()) {
                    partitions.noteEvent(p, d.map(), d.event().mark());
                    events.note(p, d.event());
                    Versioned stored = store.get(p, d.map(), d.key());
                    Versioned marker = d.marker();
                    if (stored == null || stored.supersedes(marker)) {
                        continue;
                    }
                    // as the primary did: an entry older than tombstoneTtl expires without a marker
                    if (d.expired() && (marker.writeMillis() >= tombstoneLimit || holdsTombstones(d.map()))) {
                        store.put(p, d.map(), d.key(), marker);
                    } else {
                        store.remove(p, d.map(), d.key());
                    }
                    changed[0] = true;
                }
            });
            if (changed[0]) {
                partitions.rewritten(p); // only when this member serves it
            }
        });
        return new Ack();
    }

    public KeyMeter keyMeter() {
        return keyMeter;
    }

    /** Periodic catch-up for writes missed by temporarily unavailable replicas. */
    public void retryHints() {
        replication.retry();
    }

    private Message handleBackup(Backup backup) {
        int p = backup.partition();
        BackupVerdict verdict;
        try {
            if (p < 0 || p >= ownership.length) {
                // no such partition: refused as such, nothing to record
                verdict = partitions.applyBackup(
                        p,
                        backup.map(),
                        backup.key(),
                        backup.value(),
                        backup.epoch(),
                        backup.event().mark());
            } else {
                // Under one lock with the copy: once primary, this member answers an attempt sent again.
                UncheckedIOException[] unsynced = {null};
                verdict = durably(p, backup.map(), backup.key(), unsynced, () -> {
                    BackupVerdict v = partitions.applyBackup(
                            p,
                            backup.map(),
                            backup.key(),
                            backup.value(),
                            backup.epoch(),
                            backup.event().mark());
                    if (v == BackupVerdict.ACCEPTED) events.note(p, backup.event());
                    WriteReceipt receipt = backup.receipt();
                    if (v == BackupVerdict.ACCEPTED && receipt != null) {
                        ownership[p].receipts.remember(receipt, receipt.keyed() ? backup.key() : null, clock.millis());
                    }
                    return v;
                });
                if (unsynced[0] != null) throw unsynced[0];
            }
        } catch (UncheckedIOException | StoreFullException e) {
            return refusedBackup(backup.map(), e);
        }
        if (verdict == BackupVerdict.ACCEPTED) keyMeter.backup(backup.map(), backup.key());
        return new BackupAck(verdict, partitions.epoch(p));
    }

    /** Not acknowledged: the primary keeps the write as a hint and sends it again later. */
    private Failure refusedBackup(String map, RuntimeException e) {
        long now = clock.millis();
        long last = lastBackupRefusalLog;
        if (now - last >= BACKUP_REFUSAL_LOG_INTERVAL_MILLIS) {
            lastBackupRefusalLog = now;
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "Backup copies refused here, " + map + " first: " + e.getMessage()
                            + " (logged once a minute at most)");
        }
        return new Failure(e.getMessage());
    }

    /** {@link #handleBackup} for a group, made durable once. It is acknowledged whole, or not at all. */
    private Message handleBackups(Backups group) {
        int p = group.partition();
        String map = group.map();
        if (p < 0 || p >= ownership.length) return new Failure("No partition " + p);
        BackupVerdict[] verdict = {BackupVerdict.ACCEPTED};
        RuntimeException[] refused = {null};
        List<Backups.Write> taken = new ArrayList<>(group.writes().size());
        try {
            UncheckedIOException[] unsynced = {null};
            durably(p, null, null, unsynced, () -> {
                store.inBatch(p, () -> {
                    for (Backups.Write w : group.writes()) {
                        try {
                            verdict[0] = partitions.applyBackup(
                                    p,
                                    map,
                                    w.key(),
                                    w.value(),
                                    group.epoch(),
                                    w.event().mark());
                        } catch (UncheckedIOException | StoreFullException e) {
                            if (refused[0] == null) refused[0] = e; // the others may fit
                            continue;
                        }
                        if (verdict[0] != BackupVerdict.ACCEPTED) return; // for the same reason, every write
                        events.note(p, w.event());
                        taken.add(w);
                    }
                });
                for (Backups.Write w : taken) {
                    WriteReceipt receipt = w.receipt();
                    if (receipt != null)
                        ownership[p].receipts.remember(receipt, receipt.keyed() ? w.key() : null, clock.millis());
                }
                return null;
            });
            if (unsynced[0] != null) throw unsynced[0];
        } catch (UncheckedIOException unsynced) {
            return refusedBackup(map, unsynced);
        }
        if (refused[0] != null) return refusedBackup(map, refused[0]);
        for (Backups.Write w : taken) keyMeter.backup(map, w.key());
        return new BackupAck(verdict[0], partitions.epoch(p));
    }

    /**
     * Counts the live, unexpired entries of the partitions this node is primary for; clears
     * every partition. A count reads the store's counter of a partition where no entry of the map
     * can expire, and scans the others. A partition whose copy lacks entries of the map (its store
     * was full, {@link PartitionService#lacks(int, String)}) is not counted: the scan fails and the
     * caller asks again, as a read of a lacking key waits (a page waits the same way, {@link
     * #handlePage}). A persistent map is cleared entry by entry, with removal markers: a member that comes back on its disk within {@code tombstoneTtl} keeps its copies, and
     * the markers are what stops their entries from coming back.
     */
    private ScanResult handleScan(Scan scan) {
        long[] count = {0};
        long now = clock.millis();
        if (scan.kind() == Scan.Kind.CLEAR) requireClientWrite(scan.map());
        if (scan.kind() == Scan.Kind.CLEAR && backFromPause()) throw pausedRefusal(); // the caller asks again
        // nothing read nor cleared here: the caller starts over, and gives up once its own view lacks the members too
        quorums.check(scan.map(), scan.kind() != Scan.Kind.CLEAR);
        for (int p = 0; p < partitions.partitionCount(); p++) {
            int partition = p;
            if (scan.kind() == Scan.Kind.CLEAR) {
                partitions.withLock(p, () -> {
                    // A long stop between partitions must not date old removals from the wake-up.
                    if (backFromPause()) throw pausedRefusal();
                    if (config.persistent(scan.map())) {
                        markRemoved(partition, scan.map());
                    } else {
                        store.removeMap(partition, scan.map());
                    }
                    partitions.cleared(partition, scan.map());
                    ownership[partition].removals++;
                    if (partitions.serves(partition)) {
                        events.cleared(partition, scan.map());
                    }
                });
                continue;
            }
            if (!partitions.isPrimary(p)) {
                continue;
            }
            partitions.awaitReady(p);
            boolean lacks = partitions.withLock(p, () -> {
                if (partitions.lacks(partition, scan.map())) {
                    return true;
                }
                primarySince(partition, now);
                if (scan.kind() == Scan.Kind.SIZE && store.expiringCount(partition, scan.map()) == 0) {
                    count[0] += store.liveCount(partition, scan.map());
                    return false;
                }
                forEachLive(partition, scan.map(), now, v -> count[0]++);
                return false;
            });
            if (lacks) {
                // nothing counted: the caller starts over, until the copy is whole or operationTimeout
                throw new LegioException("Partition " + partition + " of " + scan.map() + " lacks entries the store"
                        + " of " + membership.self().host() + ":"
                        + membership.self().port()
                        + " could not hold: the map is counted or listed once they are back");
            }
        }
        return new ScanResult(count[0]);
    }

    /**
     * Replaces every live entry of {@code map} in the partition by a removal marker newer than it.
     * Caller holds the partition lock.
     */
    private void markRemoved(int partition, String map) {
        List<EntryVersion> live = new ArrayList<>();
        forEachVersion(partition, map, v -> {
            if (!v.removed()) {
                live.add(v);
            }
        });
        // The keys this copy could not store get a marker too: an older version pulled later
        // from another copy does not come back.
        List<byte[]> lacking = new ArrayList<>();
        for (byte[] key : partitions.lacking(partition, map)) {
            if (store.get(partition, map, key) == null) {
                lacking.add(key);
            }
        }
        if (live.isEmpty() && lacking.isEmpty()) {
            return;
        }
        // Walking a large partition may itself have spanned a stop.
        if (backFromPause()) throw pausedRefusal();
        long now = hybridClock.now();
        String writer = membership.self().uuid();
        store.inBatch(partition, () -> {
            for (EntryVersion v : live) {
                store.put(partition, map, v.key(), new Versioned(null, Math.max(now, v.timestamp() + 1), writer));
            }
            for (byte[] key : lacking) {
                store.put(partition, map, key, new Versioned(null, now, writer));
            }
        });
    }

    @Override
    public int partitionOf(String map, byte[] key) {
        return partitions.partitionOf(key);
    }

    @Override
    public Member primary(int partition) {
        return membership.joined() ? partitions.table().primary(partition) : null;
    }

    @Override
    public List<byte[]> localKeys(String map) {
        List<byte[]> keys = new ArrayList<>();
        for (int p = 0; p < partitions.partitionCount(); p++) {
            int partition = p;
            partitions.withLock(p, () -> {
                if (partitions.isPrimary(partition)) {
                    long now = clock.millis();
                    primarySince(partition, now);
                    forEachLive(partition, map, now, v -> keys.add(v.key()));
                }
            });
        }
        return keys;
    }

    @Override
    public List<KeyValue> primaryEntries(String map, int partition) {
        return partitions.withLock(partition, () -> {
            if (!partitions.serves(partition, map) || partitions.lacks(partition, map)) {
                return null;
            }
            List<KeyValue> entries = new ArrayList<>();
            long now = clock.millis();
            primarySince(partition, now);
            store.forEach(partition, map, e -> {
                if (!e.value().removed() && !isExpired(partition, map, e.key(), e.value(), now)) {
                    entries.add(new KeyValue(e.key(), e.value().value()));
                }
            });
            return entries;
        });
    }

    @Override
    public List<KeyValue> primaryEntries(String map, int partition, List<byte[]> keys) {
        return readPrimary(map, partition, () -> keys);
    }

    @Override
    public boolean primaryVersions(String map, int partition, java.util.function.Consumer<EntryVersion> visitor) {
        return partitions.withLock(partition, () -> {
            if (!partitions.serves(partition, map) || partitions.lacks(partition, map)) return false;
            forEachVersion(partition, map, visitor);
            return true;
        });
    }

    /**
     * The version of every entry of the map in the partition, removal markers included, a page at a time:
     * a scan that needs no value must not have the store copy them. Caller holds the lock all along.
     */
    private void forEachVersion(int partition, String map, java.util.function.Consumer<EntryVersion> visitor) {
        long cursor = 0;
        do cursor = store.forEachVersion(partition, map, cursor, MAX_PAGE, visitor);
        while (cursor != 0);
    }

    /** {@link #forEachVersion}, for the entries neither removed nor expired at {@code now}. */
    private void forEachLive(int partition, String map, long now, java.util.function.Consumer<EntryVersion> visitor) {
        forEachVersion(partition, map, v -> {
            if (!v.removed() && !isExpired(partition, map, v.key(), v.expiry(), v.writeMillis(), now)) {
                visitor.accept(v);
            }
        });
    }

    /**
     * Background purge: returns how long to wait before the next run. Goes on where the previous run
     * stopped, map by map and partition by partition, until {@link #EXPIRY_BUDGET} entries were examined
     * or every partition was visited once; a partition lock is held for at most {@link #EXPIRY_CHUNK}
     * entries. The more entries there are to examine, the closer the runs ({@link #expiryPause}): an
     * expired entry waits for one round over the partitions, so the length of a round bounds the memory
     * of the expired entries, whatever the number of entries and the rate of the writes.
     * A map within its size limit with neither entries that can expire nor removal markers ({@link
     * PartitionStore#expiringCount}, {@link PartitionStore#removedCount}) is skipped without reading
     * its entries. Drops removal markers older than {@code tombstoneTtl} (judged by the physical part of their
     * timestamp) and turns expired entries into removal markers (dropped at once when older than
     * {@code tombstoneTtl}). On a backup, only a time to live over for {@link #BACKUP_EXPIRY_DELAY_MILLIS} is
     * judged here; the primary counts the expirations and tells the backups.
     */
    public Duration expire() {
        long now = clock.millis();
        long tombstoneLimit = now - config.tombstoneTtl().toMillis();
        int count = partitions.partitionCount();
        if (expiryRoundBegan == 0) {
            expiryRoundBegan = now;
        }
        // A run that comes late, on a busy machine, makes up for the delay: the round keeps its length.
        long late = EXPIRY_BUDGET * (now - expiryRanAt) / Math.max(1, expiryPauseMillis);
        int budget = (int) Math.clamp(late, EXPIRY_BUDGET, 10L * EXPIRY_BUDGET);
        expiryRanAt = now;
        long runs = expiryRuns;
        expiryRuns = 0; // a run that fails has the next one count again
        if (runs == 0) { // about every second, however close the runs are
            keyMeter.expire();
            orders.dropIdle(clock.nanos());
            long[] entries = {0};
            for (int p = 0; p < count; p++) {
                int partition = p;
                partitions.withLock(p, () -> {
                    primarySince(partition, now);
                    ownership[partition].receipts.expire(now);
                    if (expiryBehind) {
                        entries[0] += entriesToExamine(partition);
                    }
                });
            }
            expiryEntries = Math.max(expiryEntries, entries[0]);
            expiryPauseMillis = expiryPause(Math.max(expiryEntries, expiryLastEntries));
            runs = EXPIRY_PERIOD.toMillis() / expiryPauseMillis;
        }
        int examined = 0;
        int visited = 0;
        while (examined < budget && visited < count) {
            int p = expiryPartition;
            int limit = Math.min(EXPIRY_CHUNK, budget - examined);
            List<Dropped> dropped = new ArrayList<>(0);
            long[] epoch = {0};
            int seen = partitions.withLock(p, () -> {
                primarySince(p, now);
                epoch[0] = partitions.epoch(p);
                int[] n = {0};
                store.inBatch(p, () -> n[0] = expireStep(p, limit, now, tombstoneLimit, dropped));
                return n[0];
            });
            discard(p, epoch[0], dropped);
            examined += Math.max(1, seen); // a step that finds nothing still counts: the loop ends
            if (expiryMap == null) { // the partition is done
                expiryPartition = (p + 1) % count;
                visited++;
                if (expiryPartition == 0) {
                    long end = clock.millis();
                    expiryRoundMillis = end - expiryRoundBegan;
                    expiryRoundBegan = end;
                    expiryLastEntries = expiryEntries;
                    expiryEntries = 0;
                }
            }
        }
        expiryBehind = visited < count;
        expiryRuns = runs - 1;
        return Duration.ofMillis(expiryPauseMillis);
    }

    /**
     * Milliseconds between two runs that examine {@link #EXPIRY_BUDGET} of {@code entries} each, for a
     * round of {@link #EXPIRY_ROUND_MILLIS}. A round takes longer past 30 million entries, and up to twice
     * as long when the writes add most of the entries after the count.
     */
    static long expiryPause(long entries) {
        long pause = EXPIRY_BUDGET * EXPIRY_ROUND_MILLIS / Math.max(1, entries);
        return Math.clamp(pause, EXPIRY_MIN_PAUSE_MILLIS, EXPIRY_PERIOD.toMillis());
    }

    /** Entries {@link #expire()} reads in a partition, removal markers included. Caller holds the lock. */
    private long entriesToExamine(int p) {
        long entries = 0;
        for (String map : store.maps(p)) {
            int removed = store.removedCount(p, map);
            if (removed != 0 || store.expiringCount(p, map) != 0) {
                entries += store.liveCount(p, map) + Math.max(0, removed);
            }
        }
        return entries;
    }

    /**
     * Longest time an expired entry may now wait for {@link #expire()}: the last round over all
     * partitions, or the current one once it has taken longer. Zero before the first run.
     */
    public Duration expiryLag() {
        long began = expiryRoundBegan;
        long current = began == 0 ? 0 : clock.millis() - began;
        return Duration.ofMillis(Math.max(0, Math.max(expiryRoundMillis, current)));
    }

    /**
     * Examines at most {@code limit} entries of partition {@code p} from where the purge stopped,
     * within one map; leaves {@link #expiryMap} {@code null} once the partition is done. Returns the
     * number of entries examined. Caller holds the lock.
     */
    private int expireStep(int p, int limit, long now, long tombstoneLimit, List<Dropped> dropped) {
        for (String map : store.maps(p)) {
            if (expiryMap != null) {
                int order = map.compareTo(expiryMap);
                if (order < 0 || (order == 0 && expiryCursor == 0)) {
                    continue; // already purged in this pass over the partition
                }
                if (order > 0) {
                    expiryCursor = 0; // the map stopped in has gone
                }
            }
            expiryMap = map;
            int sampled = expiryCursor == 0 ? trim(p, map, limit, now, dropped) : 0;
            if (expiryCursor == 0 && store.expiringCount(p, map) == 0 && store.removedCount(p, map) == 0) {
                if (sampled > 0) return sampled;
                continue;
            }
            List<EntryVersion> versions = new ArrayList<>();
            expiryCursor = store.forEachVersion(p, map, expiryCursor, limit - sampled, versions::add);
            expire(p, versions, now, tombstoneLimit, dropped);
            if (sampled > 0 || expiryCursor != 0 || !versions.isEmpty()) {
                return sampled + versions.size();
            }
        }
        expiryMap = null;
        expiryCursor = 0;
        return 0;
    }

    /** Whether some member still waits for the others of its cluster before serving its persistent maps. */
    private boolean restarting() {
        for (io.fginc.legio.internal.cluster.MemberRecord r : membership.records()) {
            if (r.state() == io.fginc.legio.internal.cluster.MemberState.ALIVE
                    && io.fginc.legio.internal.cluster.PersistenceAttribute.of(r.attributes())
                                    .orElse(null)
                            instanceof io.fginc.legio.internal.cluster.PersistenceAttribute.Recovering) {
                return true;
            }
        }
        Restart restart = partitions.restart();
        return restart != null && !restart.open();
    }

    private static String lostReason(String map, int partition, Restart restart) {
        return "partition " + partition + " of the persistent map " + map + " is lost: its copies were all on "
                + restart.lostMembers()
                + ", which did not come back with their data after the restart of the cluster. Start them"
                + " with it, or accept the loss (LegioNode.acceptDataLoss, POST /cluster/persistence/accept-loss)";
    }

    /**
     * Whether removal markers of {@code map} must stay whatever their age: those of a persistent map
     * until the restarted cluster had {@code tombstoneTtl} to settle its copies ({@link Restart}).
     */
    private boolean holdsTombstones(String map) {
        Restart restart = partitions.restart();
        return restart != null && restart.holdsTombstones(map);
    }

    /**
     * Purges the given entries of one partition. Caller holds the lock. Judges versions only: large
     * values kept away from the heap (file blocks) are not read.
     */
    private void expire(int p, List<EntryVersion> versions, long now, long tombstoneLimit, List<Dropped> dropped) {
        boolean primary = ownership[p].primary;
        // A primary still syncing has no place to give an event yet: its entries expire once it serves.
        boolean serving = primary && partitions.serves(p);
        for (EntryVersion v : versions) {
            if (v.removed()) {
                if (v.map().equals(Floors.MAP) && partitions.floors().ofDeclared(v.key())) {
                    if (partitions.floors().forgotten(v.key(), v.timestamp())) {
                        store.remove(p, v.map(), v.key());
                        ownership[p].removals++;
                    }
                    continue;
                }
                // The primary dates new entries after a floor: it forgets it after its backups.
                long limit = primary && v.map().equals(Floors.MAP)
                        ? tombstoneLimit - config.tombstoneTtl().toMillis() / 10
                        : tombstoneLimit;
                if (v.writeMillis() < limit && !holdsTombstones(v.map())) {
                    store.remove(p, v.map(), v.key());
                    ownership[p].removals++;
                }
                continue;
            }
            boolean gone = primary
                    ? serving && isExpired(p, v.map(), v.key(), v.expiry(), v.writeMillis(), now)
                    : v.expiry().ttlExpired(now - BACKUP_EXPIRY_DELAY_MILLIS);
            if (!gone) {
                continue;
            }
            if (primary) {
                MapCounters count = counters(v.map());
                count.expirations.increment();
                // the value is read only for the event: a version scan never loads it
                Versioned read = store.get(p, v.map(), v.key());
                EventStamp event = publish(
                        count, p, v.map(), EventType.EXPIRED, v.key(), read == null ? null : read.value(), null);
                dropped.add(new Dropped(v.map(), v.key(), v.timestamp(), v.writer(), true, event));
            }
            if (v.writeMillis() < tombstoneLimit && !holdsTombstones(v.map())) {
                store.remove(p, v.map(), v.key());
                ownership[p].removals++;
            } else {
                store.put(p, v.map(), v.key(), v.asRemoved());
            }
        }
    }

    /** Gives out the event of a change and counts the subscriptions it goes to. Caller holds the lock. */
    private EventStamp publish(
            MapCounters count, int p, String map, EventType type, byte[] key, byte[] oldValue, byte[] newValue) {
        return events.publish(count.events, p, map, type, key, oldValue, newValue);
    }

    /** The map whose write-behind queue {@code map} is; {@code null} when it is no such queue. */
    public static String queueOwner(String map) {
        return map.startsWith(WriteBehind.PREFIX) ? map.substring(WriteBehind.PREFIX.length()) : null;
    }

    private MapConfig settings(String map) {
        return settings.computeIfAbsent(map, config::mapConfig);
    }

    private MapCounters counters(String map) {
        return counters.computeIfAbsent(map, n -> new MapCounters());
    }

    private boolean isSelf(Member m) {
        return m != null && m.uuid().equals(membership.self().uuid());
    }

    /** Milliseconds of a non-negative duration; a positive one is at least 1 ms. */
    private static long millis(Duration d) {
        return d.isZero() ? 0 : Math.max(1, TimeUnit.MILLISECONDS.convert(d));
    }

    private void sleep(long millis) {
        try {
            scheduler.sleep(Duration.ofMillis(millis));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted", e);
        }
    }
}
