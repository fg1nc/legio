package io.fginc.legio.internal.node;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapSummary;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.RestoreMode;
import io.fginc.legio.TcpStats;
import io.fginc.legio.TlsConfig;
import io.fginc.legio.TlsStatus;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Consensus;
import io.fginc.legio.engine.PeerReplication;
import io.fginc.legio.internal.cluster.CompositeDiscovery;
import io.fginc.legio.internal.cluster.Majority;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.cluster.MulticastDiscovery;
import io.fginc.legio.internal.cluster.PersistenceAttribute;
import io.fginc.legio.internal.cluster.SeedDiscovery;
import io.fginc.legio.internal.cluster.SwimMembership;
import io.fginc.legio.internal.crypto.EncryptedMaps;
import io.fginc.legio.internal.crypto.MapCipher;
import io.fginc.legio.internal.crypto.Protection;
import io.fginc.legio.internal.data.BlockCopies;
import io.fginc.legio.internal.data.MapEvents;
import io.fginc.legio.internal.data.MapService;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.data.StorageStats;
import io.fginc.legio.internal.nearcache.NearCachedMaps;
import io.fginc.legio.internal.net.HandshakeException;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.internal.partition.AntiEntropy;
import io.fginc.legio.internal.partition.BlockScrub;
import io.fginc.legio.internal.partition.Floors;
import io.fginc.legio.internal.partition.Handover;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.Restart;
import io.fginc.legio.internal.partition.TrackedStore;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.internal.serial.SerialFilter;
import io.fginc.legio.internal.store.BlockPartitionStore;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.internal.store.MemoryBlockStore;
import io.fginc.legio.internal.store.SplitPartitionStore;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.spi.BlockStore;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Discovery;
import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.NearCacheProvider;
import io.fginc.legio.spi.OffHeapStore;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.QueryStore;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.StoreFullException;
import io.fginc.legio.spi.Transport;
import io.fginc.legio.spi.TransportFactory;
import io.fginc.legio.spi.TransportSecurity;
import io.fginc.legio.spi.ValueCipherProvider;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.random.RandomGenerator;
import javax.net.ssl.SSLContext;

/**
 * Assembles one node: picks the implementations (configured or default), wires each service's
 * messages and membership events, runs the timers and the lifecycle. No business logic here.
 *
 * <p>Threads, timers, waits and randomness come from a {@link Machine}: real ones by default, a
 * simulated one in deterministic tests.
 */
public final class Node {

    private static final System.Logger LOG = System.getLogger(Node.class.getName());

    /** Directory of the blocks on disk under the node's data directory. */
    private static final String BLOCK_DIR = "blocks";

    /** Directory of the persistent maps under the node's data directory. */
    private static final String MAPS_DIR = "maps";

    /** Directory of the Raft state of the CP groups, under the directory of the persistent maps. */
    private static final String RAFT_DIR = "raft";

    /** Longest delay between two records that the node is alive, next to its blocks on disk. */
    private static final Duration ALIVE_PERIOD = Duration.ofSeconds(10);

    private final LegioConfig config;
    private final Clock clock;
    private final HybridClock hybridClock;
    private final RandomGenerator random;
    private final Serializer serializer;
    private final SerialFilter serialFilter;
    private final NodeTls tls;
    private final Transport transport;
    private final NodeIdentity identity;
    private final MaintenanceController maintenance;
    private final Member self;
    private final Scheduler scheduler;
    private final Messenger messenger;
    private final Discovery discovery;
    private final SwimMembership membership;
    private final Majority majority;
    private final ServiceRegistry services;
    private final PartitionService partitions;
    private final QueryStore<MapConfig.IndexType> indexed;
    private final AntiEntropy antiEntropy;
    private final TrackedStore tracked;
    private final MapService maps;
    private final MapEvents events;
    private final NearCachedMaps nearCaches;
    private final Maps clientMaps;
    private PeerReplication replication;
    private final java.util.List<io.fginc.legio.engine.EngineHost.Engine> boundEngines;
    /** Absent on members without consensus. */
    private final Consensus raft;

    private final CpProbe cpProbe;

    private final LinkProbe links;
    private final KeyProbe keys;
    private final StorageStats storage;
    private final BlockCopies blockCopies;
    private final BlockStore blocks;
    private final BlockPartitionStore blockEntries;
    /** The persistent maps on disk; {@code null} when no map is persistent, or on a lite member. */
    private final MapJournal journal;
    /** The store under the journal and the blocks: closed last when it is closeable. */
    private final PartitionStore memory;
    /** The store of the maps kept off-heap, inside {@link #memory}; {@code null} when none is. */
    private final OffHeapStore offHeap;
    /** When this node was last alive before this start, as its journal recorded it. */
    private long journalLastAlive;
    /** Entries the journal held at start. */
    private long journalEntries;
    /** Time reading the journal took at start. */
    private Duration journalRecovery = Duration.ZERO;

    private final MapBackups backups;

    private final JvmProbe jvm;
    private final TrafficProbe traffic;
    private final ClusterInfoCollector info;
    private final AtomicBoolean stopped = new AtomicBoolean();
    private volatile boolean running;

    /** A node on the real machine: threads, real time, secure randomness. */
    public Node(LegioConfig config, QueryStore.Provider<MapConfig.IndexType> queries) {
        this(config, Machine.real(), queries);
    }

    /** A node on {@code machine}; the node closes the machine's scheduler when it stops. */
    public Node(LegioConfig config, Machine machine, QueryStore.Provider<MapConfig.IndexType> queries) {
        this.config = config;
        this.scheduler = machine.scheduler();
        this.random = machine.random();
        this.clock = config.clock() != null ? config.clock() : SystemClock.INSTANCE;
        java.util.List<Class<?>> applicationTypes =
                new ArrayList<>(config.registeredTypes().keySet());
        config.typeSerializers().forEach(t -> applicationTypes.add(t.type()));
        this.serialFilter = new SerialFilter(config.javaSerializationAllow(), applicationTypes);
        this.serializer = config.serializer() != null
                ? config.serializer()
                : new DefaultSerializer(
                        config.typeSerializers(), config.registeredTypes(), config.javaSerialization(), serialFilter);
        String host =
                config.publicAddress() != null ? config.publicAddress() : NetworkExposure.defaultPublicHost(config);
        ValueCipherProvider.Codec cipher;
        NearCacheProvider cacheProvider;
        ServiceRegistry.Resolution enabled;
        Consensus.Provider provider;
        try {
            NetworkExposure.check(config, host);
            if (queries == null
                    && config.maps().values().stream()
                            .anyMatch(map -> !map.indexes().isEmpty()))
                throw new LegioException("Map indexes require legio-query on all data members");
            provider = config.cpMemberCount() > 0 ? ConsensusHost.provider() : null;
            enabled = ServiceRegistry.resolve(config.services(), config.computeWorker());
            cipher = cipher(config, random);
            cacheProvider = config.maps().values().stream().anyMatch(map -> map.nearCache() != null)
                    ? NearCachedMaps.provider()
                    : null;
            this.tls = new NodeTls(config, scheduler);
            this.transport = openTransport(config, tls.context());
        } catch (LegioException e) {
            scheduler.close();
            throw e;
        }
        try {
            this.identity = NodeIdentity.open(
                    config, () -> NodeIdentity.randomUuid(machine.random()), NodeIdentity.defaultBase(config));
        } catch (LegioException e) {
            scheduler.close();
            transport.close();
            throw e;
        }
        try {
            this.self = new Member(identity.uuid(), host, transport.port(), config.liteMember());
        } catch (IllegalArgumentException malformed) {
            scheduler.close();
            transport.close();
            identity.close();
            throw new LegioException("Cannot start node: " + malformed.getMessage(), malformed);
        }
        this.hybridClock = new HybridClock(clock, config.maxClockDrift());
        this.messenger =
                new Messenger(transport, scheduler, config.callTimeout(), hybridClock, config.maxMessageBytes());
        try {
            this.discovery = buildDiscovery();
        } catch (IOException e) {
            scheduler.close();
            transport.close();
            identity.close();
            throw new LegioException("Cannot start discovery: " + e.getMessage(), e);
        }
        int partitionCount = config.partitionCount();
        this.blocks = openBlocks(config, identity, self.lite(), () -> {
            scheduler.close();
            transport.close();
            identity.close();
            discovery.close();
        });
        PartitionStore heap = config.partitionStore() != null
                ? config.partitionStore().apply(partitionCount)
                : new InMemoryPartitionStore(partitionCount);
        try {
            this.offHeap = config.offHeap() && !self.lite() ? OffHeapStores.open(config, partitionCount) : null;
        } catch (RuntimeException e) {
            closeStore(heap);
            blocks.close();
            scheduler.close();
            transport.close();
            identity.close();
            discovery.close();
            throw e;
        }
        PartitionStore memory = offHeap == null ? heap : new SplitPartitionStore(heap, offHeap, config::offHeap);
        this.memory = memory;
        try {
            this.journal = openJournal(machine, memory);
        } catch (RuntimeException e) {
            closeStore(memory);
            blocks.close();
            scheduler.close();
            transport.close();
            identity.close();
            discovery.close();
            throw e;
        }
        this.tracked = new TrackedStore(journal != null ? journal : memory, partitionCount);
        BlockPartitionStore store = new BlockPartitionStore(tracked, blocks, EngineBinaryMaps::isBlockMap);
        this.blockEntries = store;
        try {
            if (journal != null) {
                journalLastAlive = restoreMaps(journal);
            }
            restoreBlocks(store, partitionCount);
            try {
                this.indexed = queries == null
                        ? null
                        : java.util.Objects.requireNonNull(queries.open(
                                store,
                                partitionCount,
                                map -> config.mapConfig(map).indexes(),
                                serializer));
            } catch (RuntimeException failure) {
                throw new LegioException("Cannot initialize legio-query", failure);
            }
        } catch (RuntimeException e) {
            if (journal != null) {
                journal.close();
            }
            closeStore(memory);
            blocks.close();
            scheduler.close();
            transport.close();
            identity.close();
            discovery.close();
            throw e instanceof LegioException le
                    ? le
                    : new LegioException("Cannot read the file blocks of " + blocks + ": " + e.getMessage(), e);
        }

        PartitionStore dataStore = indexed == null ? store : indexed;
        this.membership = new SwimMembership(
                config, self, clock.millis(), clock, scheduler, machine.random(), messenger, discovery);
        this.majority = new Majority(membership);
        this.partitions = new PartitionService(config, membership, dataStore, scheduler, messenger, clock);
        if (journal != null)
            for (int p = 0; p < partitionCount; p++) partitions.floors().recover(p);
        if (journal != null) {
            Restart restart = new Restart(
                    journal,
                    this::persistent,
                    self,
                    partitionCount,
                    config.backupCount(),
                    config.tombstoneTtl(),
                    config.persistenceRecoveryTimeout(),
                    journalLastAlive,
                    journalEntries > 0,
                    clock::millis);
            partitions.restartWith(restart);
            membership.setPersistenceAttribute(PersistenceAttribute.KEY, PersistenceAttribute.encode(restart.state()));
        }
        this.backups = new MapBackups(
                membership,
                partitions,
                map -> MapService.queueOwner(map) == null && config.persistent(map),
                serializer,
                config.persistence(),
                partitionCount,
                config.callTimeout().compareTo(Duration.ofSeconds(30)) > 0
                        ? config.callTimeout()
                        : Duration.ofSeconds(30),
                clock::millis);
        this.antiEntropy = new AntiEntropy(partitions, dataStore, tracked, messenger, clock);
        this.events = new MapEvents(config, clock, scheduler, membership, partitions, messenger, this::newId);
        this.maps = new MapService(
                config,
                clock,
                hybridClock,
                scheduler,
                membership,
                partitions,
                dataStore,
                tracked.orders(),
                messenger,
                events,
                this::offHeapUsage,
                map -> config.fileMinCopies() > 0 && EngineBinaryMaps.scopeOf(map) != null
                        ? config.fileMinCopies()
                        : 0);
        this.nearCaches =
                cacheProvider == null ? null : new NearCachedMaps(maps, this::nearCacheSettings, clock, cacheProvider);
        this.clientMaps = clientMaps(cipher, nearCaches == null ? maps : nearCaches);
        this.raft = provider == null ? null : consensus(provider, machine);
        this.cpProbe = new CpProbe(membership, messenger, raft);

        this.blockCopies = new BlockCopies(
                config.backupCount(), membership, partitions, dataStore, messenger, EngineBinaryMaps::isBlockMap);
        this.links = new LinkProbe(membership, messenger, transport);
        this.keys = new KeyProbe(membership, messenger, partitions, maps.keyMeter(), this::encrypted);
        this.storage =
                new StorageStats(membership, partitions, dataStore, messenger, this::offHeapUsage, blockCopies, maps);
        this.jvm = new JvmProbe(membership, messenger);
        this.traffic = new TrafficProbe(membership, messenger);
        this.info = new ClusterInfoCollector(
                config.clusterName(), config.backupCount(), membership, partitions, storage, maps.quorums());

        this.services = new ServiceRegistry(enabled, membership, messenger, config.callTimeout());
        var engines = new EngineBindings(
                config,
                config.cpVoters().isEmpty() ? null : raft,
                membership,
                partitions,
                maps,
                services,
                clock,
                scheduler,
                messenger.maxItemBytes(),
                this::randomLong);
        var bound = engines.bind(enabled.services());
        this.boundEngines = java.util.List.copyOf(bound.values());
        membership.registerHandlers();
        partitions.registerHandlers();
        maps.registerHandlers();
        events.registerHandlers();

        storage.registerHandlers();
        blockCopies.registerHandlers();
        membership.addListener(partitions);

        membership.addListener(events);
        membership.addListener(maps.quorums());
        if (transport instanceof TcpTransport tcp) membership.addListener(new DepartureLinks(tcp));
        partitions.handOverWith(Handover.of(events, maps.handover()));
        partitions.resolveConflictsWith(maps.conflicts());
        this.maintenance = new MaintenanceController(this, membership, identity.directory());
    }

    /**
     * The block store the configuration asks for: in memory, on disk in the node's data directory,
     * or the application's. A lite member holds no block: always in memory.
     */
    private static BlockStore openBlocks(LegioConfig config, NodeIdentity identity, boolean lite, Runnable onFailure) {
        try {
            return openBlocks(config, identity, lite);
        } catch (RuntimeException e) {
            onFailure.run();
            throw e;
        }
    }

    private static BlockStore openBlocks(LegioConfig config, NodeIdentity identity, boolean lite) {
        if (lite) {
            return new MemoryBlockStore();
        }
        if (config.blockStore() != null) {
            return config.blockStore().get();
        }
        if (config.fileStorage() == LegioConfig.FileStorage.MEMORY) {
            return new MemoryBlockStore(config.fileStorageMaxBytes());
        }
        Path dir = config.fileStorageDir();
        if (dir == null && config.trustDirectory() == null && identity.directory() != null) {
            dir = identity.directory().resolve(BLOCK_DIR);
        }
        if (dir == null && config.dataDir() != null) {
            dir = config.dataDir().resolve(BLOCK_DIR);
        }
        if (dir == null) {
            throw new LegioException("File blocks on disk need a directory: set LEGIO_FILES_DIR or LEGIO_DATA_DIR"
                    + " (the node id is not kept on disk)");
        }
        try {
            return PersistenceProvider.load().openBlocks(dir, config.fileStorageMaxBytes(), config.fileStorageSync());
        } catch (IOException | IllegalStateException e) {
            throw new LegioException("Cannot keep file blocks in " + dir + ": " + e.getMessage(), e);
        }
    }

    /**
     * The journal of the persistent maps, in the configured directory or the node's data directory;
     * {@code null} when no map is persistent, or on a lite member, which holds no data.
     */
    private MapJournal openJournal(Machine machine, PartitionStore memory) {
        if (self.lite() || !config.persistence()) {
            return null;
        }
        Path dir = config.persistenceDir();
        if (dir == null && config.trustDirectory() == null && identity.directory() != null) {
            dir = identity.directory().resolve(MAPS_DIR);
        }
        if (dir == null && config.dataDir() != null) {
            dir = config.dataDir().resolve(MAPS_DIR);
        }
        if (dir == null) {
            throw new LegioException("Persistent maps need a directory: set LEGIO_PERSISTENCE_DIR or LEGIO_DATA_DIR"
                    + " (the node id is not kept on disk)");
        }
        MapJournal.Sync sync = switch (config.persistenceSync()) {
            case ALWAYS -> MapJournal.Sync.ALWAYS;
            case INTERVAL -> MapJournal.Sync.INTERVAL;
            case NONE -> MapJournal.Sync.NONE;
        };
        try {
            return PersistenceProvider.load()
                    .openJournal(
                            memory,
                            machine.disk(),
                            new MapJournal.Settings(dir, sync, config.persistenceLogBytes()),
                            config.partitionCount(),
                            new MapJournal.Kept() {
                                @Override
                                public boolean map(String map) {
                                    return persistent(map);
                                }

                                @Override
                                public boolean entry(String map, byte[] key) {
                                    return !map.equals(Floors.MAP) || keepsFloors(Floors.map(key));
                                }
                            },
                            task -> scheduler.execute("persistence", task),
                            clock::millis);
        } catch (IOException | IllegalStateException e) {
            throw new LegioException("Cannot keep the persistent maps in " + dir + ": " + e.getMessage(), e);
        }
    }

    /** Whether {@code map} is kept on disk: a persistent map, or the write-behind queue of one. */
    private boolean persistent(String map) {
        if (map.equals(Floors.MAP)) return true;
        String owner = MapService.queueOwner(map);
        return config.persistent(owner != null ? owner : map);
    }

    /**
     * Whether the destructions of {@code map} are kept on disk: only where its entries may come back
     * from a disk. Those of a map in memory must neither wait for the disk nor fail with it.
     */
    private boolean keepsFloors(String map) {
        return persistent(map) || EngineBinaryMaps.isBlockMap(map);
    }

    /**
     * Brings back the persistent maps a previous run of this node left on disk. A recovered
     * timestamp may come from a remote writer, so the hybrid clock follows the maximum only
     * within the drift limit. Even after a larger wall-clock rollback, MapService dates each
     * write after the version already stored for that key.
     * Whether the node keeps them is decided once it sees the cluster ({@link Restart}). Returns
     * when the node was last alive before this start.
     */
    private long restoreMaps(MapJournal journal) {
        long lastAlive = journal.lastAlive();
        long started = System.nanoTime();
        MapJournal.Recovery recovery;
        try {
            recovery = journal.recover();
        } catch (IOException e) {
            throw new LegioException(
                    "Cannot read the persistent maps in " + journal.directory() + ": " + e.getMessage(), e);
        } catch (StoreFullException e) {
            throw new LegioException(
                    "Cannot read the persistent maps in " + journal.directory() + ": " + e.getMessage()
                            + ". Raising the off-heap limit lets the member start, but a journal written by"
                            + " an older version may then bring back a write it refused for lack of room:"
                            + " check the recovery of an old journal in the README first",
                    e);
        }
        journalEntries = recovery.entries();
        journalRecovery = Duration.ofNanos(System.nanoTime() - started);
        if (recovery.partitions() > 0) {
            hybridClock.update(recovery.maxTimestamp());
            long millis = journalRecovery.toMillis();
            LOG.log(
                    System.Logger.Level.INFO,
                    "Recovered " + recovery.entries() + " entr(ies) of persistent maps in " + recovery.partitions()
                            + " partition(s) (" + recovery.bytes() / (1024 * 1024) + " MiB) from "
                            + journal.directory() + " in " + millis + " ms");
        }
        if (!recovery.damaged().isEmpty()) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Damaged files of persistent maps in partition(s) " + recovery.damaged()
                            + ". Check the recovery logs for details.");
        }
        return lastAlive;
    }

    /**
     * Brings back the blocks a previous run of this node left in its block store, unless the node
     * was down for longer than the tombstone time to live: the other members may then have
     * forgotten deletions those blocks would undo, so they are discarded and the node catches up
     * from the other copies, as a node without disk does. Only the blocks go: the persistent maps
     * already read back from the journal stay, their own restart decides what to keep.
     */
    private void restoreBlocks(BlockPartitionStore store, int partitionCount) {
        if (blocks instanceof PersistenceProvider.Blocks disk) {
            long lastAlive = disk.lastAlive();
            long down = clock.millis() - lastAlive;
            if (disk.blockCount() > 0
                    && (lastAlive == 0 || down > config.tombstoneTtl().toMillis())) {
                long count = disk.blockCount();
                for (int p = 0; p < partitionCount; p++) {
                    store.discardBlocks(p);
                }
                LOG.log(
                        System.Logger.Level.INFO,
                        "Discarded " + count + " file block(s) in " + disk.directory() + ": the node was down for "
                                + (lastAlive == 0 ? "an unknown time" : Duration.ofMillis(down))
                                + ", longer than tombstoneTtl " + config.tombstoneTtl());
            }
            disk.markAlive(clock.millis());
        }
        int found = store.recover(partitionCount);
        if (found > 0) {
            LOG.log(
                    System.Logger.Level.INFO,
                    "Found " + found + " file block(s) (" + blocks.usedBytes() / (1024 * 1024) + " MiB) in " + blocks);
        }
    }

    /**
     * The maps as this JVM's application uses them: encrypted where the configuration says so,
     * with this JVM's keys, above the near caches. Without a key provider, nothing is encrypted.
     */
    private Maps clientMaps(ValueCipherProvider.Codec cipher, Maps maps) {
        return cipher == null ? maps : new EncryptedMaps(maps, this::protection, cipher);
    }

    /** The settings of {@code map} for its near cache in this JVM; none for scoped binary maps. */
    private MapConfig nearCacheSettings(String map) {
        return EngineBinaryMaps.scopeOf(map) != null ? null : config.mapConfig(map);
    }

    /** The cipher of this JVM's keys, checked; {@code null} without a key provider. */
    private static ValueCipherProvider.Codec cipher(LegioConfig config, RandomGenerator random) {
        if (config.keyProvider() == null) {
            return null;
        }
        ValueCipherProvider.Codec cipher = MapCipher.create(config.keyProvider(), nonce -> {
            synchronized (random) {
                random.nextBytes(nonce);
            }
        });
        cipher.check();
        return cipher;
    }

    /** What the members may see of {@code map}: set by its {@code MapConfig}, or its binary scope. */
    private Protection protection(String map) {
        String scope = EngineBinaryMaps.scopeOf(map);
        if (scope != null) {
            return config.storagePolicy(scope).encrypted() ? Protection.KEYS_AND_VALUES : Protection.NONE;
        }
        MapConfig settings = config.mapConfig(map);
        if (!settings.encrypted()) {
            return Protection.NONE;
        }
        return settings.encryptKeys() ? Protection.KEYS_AND_VALUES : Protection.VALUES;
    }

    /**
     * Whether {@code map} is encrypted in this JVM: its values can only be read here, never by code
     * running on the members.
     */
    public boolean encrypted(String map) {
        return protection(map) != Protection.NONE;
    }

    private static Transport openTransport(LegioConfig config, SSLContext tls) {
        TransportFactory factory = config.transportFactory() != null
                ? config.transportFactory()
                : TcpTransport.factory(config.protocolVersion(), config.trustDirectory());
        TransportSecurity security = security(config, tls);
        try {
            return factory.open(new TransportFactory.Settings(
                    config.bindAddress(),
                    config.port(),
                    config.portAutoIncrement(),
                    config.callTimeout(),
                    config.callTimeout(),
                    security,
                    config.maxMessageBytes()));
        } catch (IOException e) {
            throw new LegioException("Cannot open the Legio port: " + e.getMessage(), e);
        }
    }

    /** The protection of node links the configuration asks for; {@code tls} follows the TLS stores. */
    private static TransportSecurity security(LegioConfig config, SSLContext tls) {
        TransportSecurity security = new TransportSecurity(
                tls,
                tls != null && config.tls().peerVerification() == TlsConfig.PeerVerification.HOSTNAME,
                config.clusterSecret());
        if (security.authenticated() && !security.encrypted()) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Cluster secret without TLS: nodes authenticate each other when a connection opens, but"
                            + " their traffic is NOT encrypted. A host on the network path can read it, and inject"
                            + " messages into an open connection, which runs code on this node. Set LEGIO_TLS_KEYSTORE.");
        } else if (security.encrypted() || security.authenticated()) {
            LOG.log(System.Logger.Level.INFO, "Node links: " + security);
        }
        return security;
    }

    private Discovery buildDiscovery() throws IOException {
        List<Discovery> parts = new ArrayList<>();
        if (!config.seeds().isEmpty()) {
            parts.add(new SeedDiscovery(config.seeds(), LegioConfig.DEFAULT_PORT));
        }
        if (config.multicast()) {
            parts.add(new MulticastDiscovery(
                    config.multicastGroup(),
                    config.multicastPort(),
                    config.clusterName(),
                    config.clusterSecret(),
                    self,
                    config.joinWait(),
                    clock,
                    scheduler));
        }
        parts.addAll(config.discoveries());
        return new CompositeDiscovery(parts);
    }

    /** Joins or starts a cluster (the membership then runs its own periods), then starts the periodic tasks. */
    public void start() {
        running = true;
        maintenance.restore();
        messenger.start();
        tls.start(transport);
        LOG.log(System.Logger.Level.INFO, startupMessage(config.banner(), Optional.empty()));
        awaitJoined();
        if (config.antiEntropyInterval().isPositive()) {
            // on its own thread: its calls must not hold up the timers; one round at a time
            scheduler.repeat(
                    config.antiEntropyInterval(), () -> scheduler.execute("anti-entropy", guard(antiEntropy::repair)));
        }
        // a quarter of callTimeout apart: a stop of the whole process shows (PauseFence). Keep it on the
        // scheduler's virtual threads: tasks that hold every carrier delay it as they delay waiting requests.
        maps.watchPauses();
        scheduler.repeat(MapService.pausePeriod(config.callTimeout()), guard(maps::watchPauses));
        scheduler.schedule(MapService.EXPIRY_PERIOD, this::expire);
        if (indexed != null) scheduler.repeat(Duration.ofSeconds(1), guard(maps::maintainIndexes));
        scheduler.repeat(Duration.ofSeconds(1), guard(maps::retryHints));
        if (maps.writesBehind() && !self.lite()) {
            // on its own thread: a slow store must not hold up the timers; one flush at a time
            scheduler.repeat(
                    MapService.WRITE_BEHIND_TICK,
                    () -> scheduler.execute("write-behind", guard(maps::flushWriteBehind)));
        }
        scheduler.repeat(Duration.ofSeconds(1), guard(partitions::handOff));
        scheduler.repeat(BlockCopies.PERIOD, guard(blockCopies::compare));
        scheduler.repeat(Duration.ofSeconds(1), guard(events::refresh));
        scheduler.repeat(Duration.ofSeconds(1), guard(maps::refreshFollows));

        boolean kept = config.blockStore() != null || config.fileStorage() == LegioConfig.FileStorage.DISK;
        if (config.fileStorageScrubRate() > 0 && kept && !self.lite()) {
            BlockScrub scrub = new BlockScrub(partitions, blockEntries, config.fileStorageScrubRate());
            scheduler.repeat(Duration.ofSeconds(1), guard(scrub::run));
        }
        Duration alivePeriod = config.tombstoneTtl().dividedBy(4);
        if (alivePeriod.compareTo(ALIVE_PERIOD) > 0) {
            alivePeriod = ALIVE_PERIOD;
        }
        if (blocks instanceof PersistenceProvider.Blocks disk) {
            scheduler.repeat(alivePeriod, guard(() -> disk.markAlive(clock.millis())));
        }
        if (raft != null) {
            raft.start();
        }
        if (journal != null) {
            if (config.persistenceSync() == LegioConfig.PersistenceSync.INTERVAL) {
                scheduler.repeat(config.persistenceSyncInterval(), guard(journal::syncDirty));
            }
            scheduler.repeat(alivePeriod, guard(this::markJournalAlive));
            scheduler.schedule(config.persistenceRecoveryTimeout(), guard(partitions::restartTick));
        }
        services.start(clock, scheduler);
    }

    /**
     * Records in the journal that this node is alive, once it runs: a node that waits for the
     * others of its cluster holds copies no newer than when it stopped.
     */
    private void markJournalAlive() {
        Restart restart = partitions.restart();
        if (restart != null && !restart.recovering()) {
            journal.markAlive(clock.millis());
        }
    }

    /** Waits, through the scheduler, until the membership has joined a cluster or formed one. */
    private void awaitJoined() {
        try {
            scheduler.await(membership.start());
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            String why = cause instanceof HandshakeException refused ? refused.getMessage() : String.valueOf(cause);
            throw new LegioException("Cannot join the cluster: " + why, cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted while joining the cluster", e);
        }
    }

    /** Runs the purge of expired entries, then again after the delay it asks for. */
    private void expire() {
        Duration[] next = {MapService.EXPIRY_PERIOD};
        try {
            guard(() -> next[0] = maps.expire()).run();
        } finally {
            scheduler.schedule(next[0], this::expire); // even after an Error: the next run may free memory
        }
    }

    static Runnable guard(Runnable task) {
        return () -> {
            try {
                task.run();
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "Periodic task failed", e);
            }
        };
    }

    /** Graceful stop: hands the data over, announces the departure, closes. */
    public void shutdown() {
        if (!running) {
            return;
        }
        try {
            services.drain();
            if (!self.lite()) {
                // what can reach the stores now does; the rest leaves with the partitions' data
                maps.flushAllWriteBehind();
            }
            if (replication != null) replication.leaving();
            membership.leave();
            // Served partitions until the others heard of the departure: send the last events.
            events.drain(config.operationTimeout());
            if (journal != null) {
                journal.syncDirty();
            }
        } finally {
            close(true);
        }
        LOG.log(System.Logger.Level.INFO, "Legio node " + self + " stopped");
    }

    /** Stops at once, as a killed process would: no hand-over, no goodbye. */
    public void crash() {
        close(false);
    }

    /**
     * @param answering answer first what the others sent, and wait for the answers this node expects,
     *                  at most a call timeout: past it, every caller has given up
     */
    private void close(boolean answering) {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        running = false;
        services.close();

        if (nearCaches != null) nearCaches.close();

        if (raft != null) {
            raft.stop();
        }
        if (replication != null) replication.stop();
        maps.stop();
        membership.stop();
        messenger.stop();
        if (answering && transport instanceof TcpTransport tcp) {
            tcp.drain(config.callTimeout());
        }
        scheduler.close();

        discovery.close();
        transport.close();
        if (blocks instanceof PersistenceProvider.Blocks disk) {
            try {
                disk.markAlive(clock.millis());
            } catch (UncheckedIOException e) {
                LOG.log(System.Logger.Level.WARNING, e.getMessage(), e);
            }
        }
        blocks.close();
        if (journal != null) {
            try {
                markJournalAlive();
            } catch (UncheckedIOException e) {
                LOG.log(System.Logger.Level.WARNING, e.getMessage(), e);
            }
            journal.close();
        }
        closeStore(memory);
        identity.close();
    }

    /** Closes the store of the entries when it is closeable (native memory, files). */
    private static void closeStore(PartitionStore store) {
        if (store instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception e) {
                LOG.log(System.Logger.Level.WARNING, "Cannot close the partition store: " + e.getMessage(), e);
            }
        }
    }

    public Member self() {
        return self;
    }

    public CompletableFuture<io.fginc.legio.TcpLinkStats> tcpLink(
            String source, long sourceGeneration, String target, long targetGeneration) {
        return links.read(source, sourceGeneration, target, targetGeneration);
    }

    public CompletableFuture<io.fginc.legio.KeyActivity> keyActivity(String map, byte[] key) {
        return keys.read(map, key);
    }

    public Duration expiryLag() {
        return maps.expiryLag();
    }

    public Duration antiEntropyRound() {
        return antiEntropy.roundTime();
    }

    /** The store that follows every change of the local entries; the simulations check its digests. */
    public TrackedStore tracked() {
        return tracked;
    }

    public Optional<TcpStats> tcpStats() {
        return transport instanceof TcpTransport tcp ? Optional.of(tcp.stats()) : Optional.empty();
    }

    /** TLS material of this node: what {@code LegioNode} exposes of it. */
    public Optional<TlsStatus> tlsStatus() {
        return tls.status();
    }

    public void reloadTls() {
        tls.reload();
    }

    public void reloadTls(TlsConfig stores) {
        tls.reload(stores);
    }

    public SSLContext followTls(TlsConfig stores) {
        return tls.follow(stores);
    }

    /** The ASCII banner of this node (logo, version, cluster, member, role), colored or not. */
    public String banner(boolean color) {
        return startupMessage(true, Optional.of(color));
    }

    private String startupMessage(boolean banner, Optional<Boolean> color) {
        if (banner) {
            var renderer = ClusterInfo.Renderer.find();
            if (renderer.isPresent())
                return renderer.get()
                        .banner(config.clusterName(), self, BuildInfo.version(), BuildInfo.buildTime(), color);
        }
        return "Legio " + BuildInfo.version() + (self.lite() ? " lite member " : " data member ") + self
                + " starting, cluster '" + config.clusterName() + "'";
    }

    public boolean isRunning() {
        return running;
    }

    public io.fginc.legio.ClusterState clusterState() {
        return membership.clusterState();
    }

    public void setClusterState(io.fginc.legio.ClusterState state) {
        membership.setClusterState(state);
    }

    public MaintenanceController maintenance() {
        return maintenance;
    }

    public ServiceDirectory services() {
        return services;
    }

    boolean busy() {
        return services.busy();
    }

    long missingBlocks() {
        return blockCopies.lacking();
    }

    public Membership membership() {
        return membership;
    }

    /**
     * Where this node stands during a network cut, for the work that one side only may do.
     *
     * @param allowed   whether this side may go on; when it is neither allowed nor suspended, it is not known
     *                  yet: start and publish nothing, stop nothing
     * @param suspended why this side must stop, or {@code null}
     * @param settled   whether the loss of any minority of the data members leaves the others allowed
     */
    public record Side(boolean allowed, String suspended, boolean settled) {}

    /** The side of this node at the last {@link #watchSide}; a lite member looks now. */
    public Side side() {
        Majority.Verdict verdict = majority.current();
        return new Side(verdict.side() == Majority.Side.ALLOWED, verdict.reason(), verdict.settled());
    }

    /** Follows the members that count to tell the {@link #side}. Run it several times a second on a data member. */
    public void watchSide() {
        majority.verdict();
    }

    /** How many members hold partitions, as this node sees it. */
    public int dataMembers() {
        return membership.view().dataMembers().size();
    }

    /** Members this node counts (alive or suspected), sorted by address. */
    public List<Member> members() {
        return membership.view().members();
    }

    public CompletableFuture<io.fginc.legio.JvmInfo> jvmInfo(String uuid, long generation) {
        return jvm.read(uuid, generation);
    }

    public CompletableFuture<Void> probe(Member target) {
        return membership.probeDirect(target);
    }

    /** The attributes this node publishes to the other members. */
    public Map<String, String> attributes() {
        return membership.attributes();
    }

    /** Publishes an attribute of this node; a null value removes it. */
    public void setAttribute(String key, String value) {
        membership.setAttribute(key, value);
    }

    /** True once this node is part of a cluster. */
    public boolean joined() {
        return membership.joined();
    }

    public long timestamp() {
        return hybridClock.now();
    }

    public void bindReplication(java.util.function.Function<PeerReplication.Channel, PeerReplication> bind) {
        var link = new PeerLink(this);
        replication = bind.apply(link);
        link.register(replication);
    }

    void confirmPeerCopies() throws IOException {
        if (replication != null) replication.confirmCopies();
    }

    public void pause(Duration delay) throws InterruptedException {
        scheduler.sleep(delay);
    }

    /** Installs the runtime that turns entry processors into code on this member; once, before {@link #start}. */
    public void runProcessorsWith(Maps.Processors runtime) {
        maps.runProcessorsWith(runtime);
    }

    /** Installs the runtime that tests the predicates of listeners on this member; once, before {@link #start}. */
    public void runEventPredicatesWith(Maps.EventPredicates runtime) {
        maps.runEventPredicatesWith(runtime);
    }

    /** Installs the reader of the predicates that choose the entries of an operation; once, before {@link #start}. */
    public void runSelectionsWith(Maps.Selections runtime) {
        maps.runSelectionsWith(runtime);
    }

    /** The configuration this node was built with. */
    public LegioConfig config() {
        return config;
    }

    /** Installs the runtime that calls the maps' external stores on this member; once, before {@link #start}. */
    public void runStoresWith(Maps.Stores runtime) {
        maps.runStoresWith(runtime);
    }

    /** Installs the runtime that runs the maps' conflict resolvers on this member; once, before {@link #start}. */
    public void runResolversWith(Maps.Resolvers runtime) {
        maps.runResolversWith(runtime);
    }

    /** Gives the reserved map {@code map} its own rule to settle copies; the same on every member, before {@link #start}. */
    public void settleWith(String map, Maps.Precedence rule) {
        maps.settleWith(map, rule);
    }

    /** Declares a reserved map that holds many objects; the same on every member, before {@link #start}. */
    public void holdsObjects(String map, java.util.function.UnaryOperator<byte[]> objectOf) {
        maps.floors().declare(map, objectOf);
    }

    /** Installs the class-filtered query codec on this member; once, before {@link #start}. */
    public void installQueryCodec(Maps.QueryCodec codec) {
        if (indexed != null) maps.installQueryCodec(codec);
    }

    /** The number of partitions of the cluster's maps: the same on every member. */
    public int partitionCount() {
        return config.partitionCount();
    }

    /** Process generation of a member, higher at each restart, or a sentinel when it is unknown. */
    public long generation(String uuid) {
        return membership.generation(uuid);
    }

    public java.util.Map<String, Long> memberGenerations() {
        var result = new java.util.TreeMap<String, Long>();
        for (var record : membership.records()) {
            if (record.state().counted()) result.put(record.uuid(), record.generation());
        }
        return java.util.Collections.unmodifiableMap(result);
    }

    public TrafficMeter trafficMeter() {
        return traffic.meter;
    }

    public CompletableFuture<io.fginc.legio.MapTraffic> mapTraffic(String uuid, long generation) {
        return traffic.read(uuid, generation);
    }

    /** The maps for the application: values of encrypted maps are sealed and opened here. */
    public Maps maps() {
        return clientMaps;
    }

    public List<MapSummary> compareMaps(List<String> names) {
        if (names.isEmpty()) return List.of();
        var stats = maps.compare(names);
        var summaries = new java.util.ArrayList<MapSummary>(names.size());
        for (int i = 0; i < names.size(); i++) {
            String name = names.get(i);
            MapConfig settings = config.mapConfig(name);
            summaries.add(new MapSummary(
                    name,
                    stats.isEmpty() ? null : stats.get(i),
                    settings.timeToLive(),
                    nearCaches == null || nearCacheSettings(name) == null || settings.nearCache() == null
                            ? null
                            : nearCaches.nearCacheStats(name)));
        }
        return List.copyOf(summaries);
    }

    public Scheduler scheduler() {
        return scheduler;
    }

    /** The messenger of this node; tests send peers' messages through it, forged ones included. */
    public Messenger messenger() {
        return messenger;
    }

    public java.util.List<io.fginc.legio.engine.EngineHost.Engine> engines() {
        return boundEngines;
    }

    /** Where each partition lives; tests read the partition table through it. */
    public PartitionService partitions() {
        return partitions;
    }

    /** A new random UUID, drawn from the machine's randomness (seeded in a simulation). */
    public String newId() {
        synchronized (random) {
            return NodeIdentity.randomUuid(random);
        }
    }

    /** A random number from the machine's randomness (secure, seeded in a simulation). */
    public long randomLong() {
        synchronized (random) {
            return random.nextLong();
        }
    }

    /** Name of the cluster this node joins. */
    public String clusterName() {
        return config.clusterName();
    }

    /** Physical time of this node: the configured {@code Clock}, or the machine's. */
    public Clock clock() {
        return clock;
    }

    /** The cluster as this node sees it, without network; only this node's storage is known. */
    public ClusterInfo info() {
        return info.local();
    }

    /** The cluster with the storage of every data member that answers within the call timeout. */
    public CompletableFuture<ClusterInfo> clusterInfo() {
        return info.cluster();
    }

    public Serializer serializer() {
        return serializer;
    }

    /** The classes Java deserialization accepts on this node: values, tasks, processors, errors. */
    public SerialFilter serialFilter() {
        return serialFilter;
    }

    /** Where this node keeps file blocks: memory, disk or the application's store. */
    public BlockStore blocks() {
        return blocks;
    }

    /** Where this member is in the restart of its persistent maps. */
    public io.fginc.legio.PersistenceInfo persistence() {
        Restart restart = partitions.restart();
        if (restart == null) {
            return io.fginc.legio.PersistenceInfo.NONE;
        }
        io.fginc.legio.PersistenceInfo.Phase phase = restart.recovering()
                ? io.fginc.legio.PersistenceInfo.Phase.RECOVERING
                : restart.open()
                        ? io.fginc.legio.PersistenceInfo.Phase.SERVING
                        : io.fginc.legio.PersistenceInfo.Phase.WAITING;
        return new io.fginc.legio.PersistenceInfo(
                phase,
                restart.awaited(membership.view()),
                List.copyOf(new java.util.TreeSet<>(restart.lost())),
                restart.lostMembers(),
                java.time.Instant.ofEpochMilli(restart.deadline()),
                journalInfo());
    }

    private io.fginc.legio.PersistenceInfo.Journal journalInfo() {
        MapJournal.Stats stats = journal.stats();
        return new io.fginc.legio.PersistenceInfo.Journal(
                stats.logBytes(),
                stats.snapshotBytes(),
                stats.syncs(),
                Duration.ofNanos(stats.syncNanos()),
                Duration.ofNanos(stats.maxSyncNanos()),
                stats.snapshots(),
                stats.lastSnapshotAt() == 0 ? null : java.time.Instant.ofEpochMilli(stats.lastSnapshotAt()),
                journalEntries,
                journalRecovery);
    }

    /** Backs the persistent maps of the cluster up into {@code dir}, a new or empty directory. */
    public io.fginc.legio.BackupInfo backupMaps(java.nio.file.Path dir) {
        return backups.backup(dir);
    }

    /** Merges the backup in {@code dir} into the maps of the cluster. */
    public io.fginc.legio.BackupInfo restoreMaps(java.nio.file.Path dir, RestoreMode mode) {
        return backups.restore(dir, mode);
    }

    /** Accepts the loss of the lost partitions of the persistent maps, for the whole cluster. */
    public void acceptDataLoss() {
        Restart restart = partitions.restart();
        if (restart == null) {
            throw new IllegalStateException("This member keeps no persistent map: accept the loss on one that does");
        }
        if (restart.lost().isEmpty()) {
            throw new IllegalStateException("No partition of the persistent maps is lost");
        }
        LOG.log(
                System.Logger.Level.WARNING,
                "Loss of the partitions " + new java.util.TreeSet<>(restart.lost())
                        + " of the persistent maps accepted by an operator on this member");
        membership.setPersistenceAttribute(PersistenceAttribute.ACCEPT_KEY, restart.detections());
    }

    /** The store of the maps kept off-heap; {@code null} when this node keeps none. */
    public OffHeapStore offHeap() {
        return offHeap;
    }

    /** The native memory of the off-heap maps now; {@link MemberInfo.OffHeap#NONE} when this node keeps none. */
    private MemberInfo.OffHeap offHeapUsage() {
        return offHeap == null
                ? MemberInfo.OffHeap.NONE
                : new MemberInfo.OffHeap(offHeap.usedBytes(), offHeap.reservedBytes(), offHeap.maxBytes());
    }

    /** The journal of the persistent maps; {@code null} when none is kept on this node. */
    public MapJournal journal() {
        return journal;
    }

    /** File blocks found damaged or missing on this node since it started (each was dropped here). */
    public long damagedBlocks() {
        return blockEntries.damagedBlocks();
    }

    public Map<String, MapConfig.IndexType> indexes(String map) {
        return indexed == null ? Map.of() : indexed.definitions(map);
    }

    public void changeIndex(String map, String path, MapConfig.IndexType type) {
        if (type != null && config.mapConfig(map).encrypted()) throw new IllegalArgumentException("Encrypted map");
        if (indexed == null) throw new LegioException("Map indexes require legio-query on all data members");
        indexed.change(map, path, type);
        for (int p = 0; p < config.partitionCount(); p++) {
            int partition = p;
            partitions.withLock(p, () -> indexed.invalidate(partition, map));
        }
    }

    // --- CP subsystem ---

    /** The configured consensus service, absent on a storage-only node. */
    public Consensus raftGroups() {
        return raft;
    }

    public CompletableFuture<io.fginc.legio.CpSnapshot> observeCp(boolean includePeers) {
        return cpProbe.observe(includePeers);
    }

    /** Every Raft group as this node sees it; empty without CP members. */
    public List<CpGroupInfo> cpGroups() {
        return raft != null ? raft.status() : List.of();
    }

    private Consensus consensus(Consensus.Provider provider, Machine machine) {
        var host = new ConsensusHost(membership, messenger);
        return provider.open(new Consensus.Context(
                config.cpMemberCount(),
                config.cpVoters(),
                config.cpSnapshotEntries(),
                config.operationTimeout(),
                self,
                host,
                host,
                scheduler,
                clock,
                random,
                machine.disk(),
                journal == null ? null : journal.directory().resolve(RAFT_DIR),
                this::newId));
    }
}
