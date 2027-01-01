package io.fginc.legio;

import io.fginc.legio.spi.BlockStore;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Discovery;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.MapTracer;
import io.fginc.legio.spi.OffHeapStoreProvider;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.PeerDirectoryProvider;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.TransportFactory;
import io.fginc.legio.spi.TypeSerializer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

/**
 * Settings of a Legio node. Every setting has a default, so {@code LegioNode.start()} needs none:
 * the default cluster name is {@code "legio"}, discovery uses multicast and the node listens on
 * loopback. Configure authentication and reachable addresses before joining across machines.
 *
 * <p>{@link #fromEnvironment()} reads these variables on top of the defaults. A boolean variable is
 * {@code true} or {@code false}, case ignored; any other value, like a number that does not parse,
 * fails with an {@link IllegalArgumentException} naming the variable:
 * <ul>
 *   <li>{@code LEGIO_CLUSTER_NAME}: nodes only join a cluster with the same name (default {@code legio})</li>
 *   <li>{@code LEGIO_PORT}: first port tried (default 5701, next free port up to +100 when taken)</li>
 *   <li>{@code LEGIO_BIND_ADDRESS}: address the server socket listens on (default: all interfaces with a
 *       cluster secret, TLS or {@code LEGIO_INSECURE=true}, else loopback only); see {@link Builder#bindAddress(String)}</li>
 *   <li>{@code LEGIO_PUBLIC_ADDRESS}: address announced to the other nodes (default: first LAN address,
 *       loopback when the node listens on loopback only)</li>
 *   <li>{@code LEGIO_INSECURE}: {@code true} lets a node without cluster secret nor TLS listen beyond
 *       loopback; any host that reaches its port can then run code on it. See {@link Builder#insecure(boolean)}</li>
 *   <li>{@code LEGIO_SEEDS}: comma-separated {@code host[:port]} of nodes to contact. A host name that
 *       resolves to several addresses (Docker Compose service, Kubernetes headless service) gives them all.
 *       Setting seeds turns multicast off unless {@code LEGIO_MULTICAST=true}.</li>
 *   <li>{@code LEGIO_MULTICAST}: {@code true}/{@code false}</li>
 *   <li>{@code LEGIO_MULTICAST_GROUP}, {@code LEGIO_MULTICAST_PORT}: default 239.255.76.73:54327</li>
 *   <li>{@code LEGIO_BACKUP_COUNT}: extra copies of each entry (default 1)</li>
 *   <li>{@code LEGIO_PARTITION_COUNT}: default 271; every node of a cluster must use the same value</li>
 *   <li>{@code LEGIO_LITE_MEMBER}: {@code true} makes this node a lite member, which holds no data
 *       (default {@code false})</li>
 *   <li>{@code LEGIO_ZONE}, {@code LEGIO_RACK}, {@code LEGIO_HOST}: where this node runs, for the
 *       placement of copies on distinct hosts and zones; see {@link Builder#topology(Topology)}</li>
 *   <li>{@code LEGIO_PROBE_INTERVAL_MS}, {@code LEGIO_PROBE_TIMEOUT_MS}, {@code LEGIO_INDIRECT_PROBES},
 *       {@code LEGIO_SUSPICION_TIMEOUT_MS}, {@code LEGIO_SYNC_INTERVAL_MS}: failure detection, see
 *       {@link Builder#probeInterval(Duration)} and the next settings (defaults 1000, 500, 3, 5000, 5000)</li>
 *   <li>{@code LEGIO_TASK_CONCURRENCY}: tasks of the {@link ClusterExecutor} running at once on this
 *       node (default: the number of processors)</li>
 *   <li>{@code LEGIO_BANNER}: {@code false} hides the ASCII banner logged at start</li>
 *   <li>{@code LEGIO_LOG_COLOR}: {@code auto} (default: colored banner only on a terminal and without
 *       {@code NO_COLOR}), {@code always} or {@code never}; read when the banner is logged</li>
 *   <li>{@code LEGIO_JAVA_SERIALIZATION}: {@code false} refuses Java serialization for values
 *       (default {@code true}); see {@link Builder#javaSerialization(boolean)}</li>
 *   <li>{@code LEGIO_JAVA_SERIALIZATION_ALLOW}: comma-separated classes or patterns ({@code com.acme.Order},
 *       {@code com.acme.*}, {@code com.acme.**}) that Java deserialization accepts besides the JDK and
 *       Legio; see {@link Builder#javaSerializationAllow(String...)}</li>
 *   <li>{@code LEGIO_KEY_CURRENT}, {@code LEGIO_KEY_<id>}, {@code LEGIO_HMAC_KEY}: when
 *       {@code LEGIO_KEY_CURRENT} is set, the keys of encrypted maps and file trees, see
 *       {@link KeyProvider#fromEnvironment(Map)}</li>
 *   <li>{@code LEGIO_TLS_KEYSTORE}, {@code LEGIO_TLS_KEYSTORE_PASSWORD}, {@code LEGIO_TLS_TRUSTSTORE},
 *       {@code LEGIO_TLS_TRUSTSTORE_PASSWORD}, {@code LEGIO_TLS_PEER_VERIFICATION}, {@code
 *       LEGIO_TLS_RELOAD_INTERVAL_MS}; or, for PEM files, {@code LEGIO_TLS_CERTIFICATE}, {@code
 *       LEGIO_TLS_PRIVATE_KEY}, {@code LEGIO_TLS_CA}: when the store or the files are set, mutual TLS between nodes, see {@link TlsConfig#fromEnvironment(Map)}</li>
 *   <li>{@code LEGIO_TRUST_DIR}: directory for an approved member, see {@link Builder#trustedNode(Path)}</li>
 *   <li>{@code LEGIO_CLUSTER_SECRET}: only nodes holding this secret join, see
 *       {@link Builder#clusterSecret(String)}</li>
 *   <li>{@code LEGIO_DATA_DIR}: where the node keeps its identity across restarts (default
 *       {@code ~/.legio/<cluster name>/node-<n>}); see {@link Builder#dataDir(Path)}</li>
 *   <li>{@code LEGIO_NODE_ID}: a fixed node id, for instance a StatefulSet pod name; see
 *       {@link Builder#nodeId(String)}</li>
 *   <li>{@code LEGIO_PERSIST_IDENTITY}: {@code false} draws a new id at each start and writes nothing
 *       (default {@code true})</li>
 *   <li>{@code LEGIO_FILES_STORE}: {@code memory} (default) or {@code disk}, where this node keeps
 *       the blocks of file contents; see {@link Builder#fileStorage(FileStorage)}</li>
 *   <li>{@code LEGIO_FILES_DIR}: directory of the blocks on disk (default {@code <data dir>/blocks})</li>
 *   <li>{@code LEGIO_FILES_MAX_BYTES}: most bytes of blocks this node keeps, with an optional
 *       {@code k}, {@code m}, {@code g} or {@code t} suffix (powers of 1024; default: half the maximum
 *       heap in memory, no limit on disk)</li>
 *   <li>{@code LEGIO_FILES_MIN_COPIES}: copies of a file written before its upload is confirmed
 *       (default: every copy the data members present allow); see {@link Builder#fileMinCopies(int)}</li>
 *   <li>{@code LEGIO_FILES_SYNC}: {@code false} returns from a block write before it is synced to
 *       disk (default {@code true})</li>
 *   <li>{@code LEGIO_FILES_SCRUB_RATE}: bytes of blocks on disk read back per second to find damaged
 *       ones, suffixes as above, {@code 0} for none (default {@code 8m})</li>
 *   <li>{@code LEGIO_PERSISTENT_MAPS}: comma-separated names or {@code *} patterns of the maps kept
 *       on disk across restarts; see {@link Builder#persistentMaps(String...)}</li>
 *   <li>{@code LEGIO_OFFHEAP_MAPS}: comma-separated names or {@code *} patterns of the maps kept
 *       outside the Java heap; see {@link Builder#offHeapMaps(String...)}</li>
 *   <li>{@code LEGIO_OFFHEAP_MAX_BYTES}: most bytes of native memory those maps take on this
 *       member, suffixes as above (default: no limit); see {@link Builder#offHeapMaxBytes(long)}</li>
 *   <li>{@code LEGIO_PERSISTENCE_DIR}: directory of their journals and snapshots (default
 *       {@code <data dir>/maps})</li>
 *   <li>{@code LEGIO_PERSISTENCE_SYNC}: {@code always}, {@code interval} (default) or {@code none};
 *       see {@link Builder#persistenceSync(PersistenceSync)}</li>
 *   <li>{@code LEGIO_PERSISTENCE_SYNC_INTERVAL_MS}: sync period with {@code interval} (default 100)</li>
 *   <li>{@code LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS}: wait for the members of a restarting
 *       cluster (default 300000); see {@link Builder#persistenceRecoveryTimeout(Duration)}</li>
 *   <li>{@code LEGIO_PERSISTENCE_LOG_BYTES}: journal bytes of a partition that trigger its snapshot,
 *       suffixes as above (default {@code 8m})</li>
 *   <li>{@code LEGIO_BACKUP_DIR}: directory of the backups of the persistent maps taken or restored
 *       by name; see {@link Builder#backupDir(Path)}</li>
 *   <li>{@code LEGIO_MAX_MESSAGE_BYTES}: largest message between members, suffixes as above
 *       (default {@code 64m}, from {@code 16m} to {@code 1g}); see {@link Builder#maxMessageBytes(long)}</li>
 *   <li>Installed service modules supply their own environment settings through {@link ServiceEnvironment}.</li>
 *   <li>{@code LEGIO_CP_MEMBERS}: number of CP members, 0 (default: no CP subsystem) or 3 and more;
 *       see {@link Builder#cpMemberCount(int)}</li>
 *   <li>{@code LEGIO_CP_VOTERS}: node ids of the fixed CP voters, comma-separated, 3 and more, instead
 *       of {@code LEGIO_CP_MEMBERS}; see {@link Builder#cpVoters(String...)}</li>
 *   <li>{@code LEGIO_CP_SNAPSHOT_ENTRIES}: applied Raft entries that trigger a snapshot of a CP group
 *       (default 10000); see {@link Builder#cpSnapshotEntries(int)}</li>
 *   <li>{@code LEGIO_CP_SESSION_TTL_MS}: how long the CP session of a member outlives its last heartbeat,
 *       which frees its CP locks and permits (default 30000); see {@link Builder#cpSessionTtl(Duration)}</li>
 * </ul>
 *
 * <p>Extension points ({@link io.fginc.legio.spi}): a {@link TransportFactory}, extra {@link Discovery}
 * mechanisms, a {@link Serializer} or {@link TypeSerializer}s for the built-in one, a {@link Clock},
 * a {@link PartitionStore}, a {@link BlockStore}. Unset means the built-in implementation.
 *
 * <p>Per-map settings (expiry, maximum size, encryption): {@link Builder#map(String, MapConfig)}; per
 * file tree: {@link Builder#storagePolicy(String, StoragePolicy)}.
 */
public final class LegioConfig {

    /** First TCP port tried by a member unless a different port is configured. */
    public static final int DEFAULT_PORT = 5701;

    /** Listens on every interface. */
    static final String ANY_ADDRESS = "0.0.0.0";

    /** Listens on the loopback interface only: other machines cannot connect. */
    static final String LOOPBACK_ADDRESS = "127.0.0.1";

    /** Prefix of the maps Legio uses for its own data; map patterns do not apply to them. */
    public static final String RESERVED_MAP_PREFIX = "__legio";

    /** When a change of a persistent map is on the disk; see {@link Builder#persistenceSync}. */
    public enum PersistenceSync {
        /** Before the change is acknowledged. */
        ALWAYS,
        /** Within {@link Builder#persistenceSyncInterval} after it (default). */
        INTERVAL,
        /** When the operating system writes it back. */
        NONE
    }

    /** Where a data member keeps the blocks of file contents; see {@link Builder#fileStorage}. */
    public enum FileStorage {
        /** On the Java heap: lost when the node stops. */
        MEMORY,
        /** In files under the node's data directory: kept across restarts. */
        DISK
    }

    private final String clusterName;
    private final String bindAddress;
    private final boolean insecure;
    private final int port;
    private final boolean portAutoIncrement;
    private final String publicAddress;
    private final List<String> seeds;
    private final boolean multicast;
    private final String multicastGroup;
    private final int multicastPort;
    private final int backupCount;
    private final int partitionCount;
    private final boolean liteMember;
    private final Topology topology;
    private final String nodeId;
    private final Duration baselineDelay;
    private final Path dataDir;
    private final boolean persistIdentity;
    private final boolean computeWorker;
    private final int taskConcurrency;
    private final Duration probeInterval;
    private final Duration probeTimeout;
    private final int indirectProbes;
    private final Duration suspicionTimeout;
    private final Duration antiEntropyInterval;
    private final Duration syncInterval;
    private final Duration joinWait;
    private final Duration callTimeout;
    private final Duration operationTimeout;
    private final Duration tombstoneTtl;
    private final Duration maxClockDrift;
    private final boolean banner;
    private final MapTracer mapTracer;
    private final int protocolVersion;
    private final TransportFactory transportFactory;
    private final List<Discovery> discoveries;
    private final List<Capability> services;
    private final Serializer serializer;
    private final List<TypeSerializer<?>> typeSerializers;
    private final Map<Class<?>, Integer> registeredTypes;
    private final boolean javaSerialization;
    private final List<String> javaSerializationAllow;
    private final Clock clock;
    private final IntFunction<PartitionStore> partitionStore;
    private final FileStorage fileStorage;
    private final Path fileStorageDir;
    private final long fileStorageMaxBytes;
    private final int fileMinCopies;
    private final boolean fileStorageSync;
    private final long fileStorageScrubRate;
    private final Supplier<BlockStore> blockStore;
    private final List<String> persistentMaps;
    private final List<String> offHeapMaps;
    private final long offHeapMaxBytes;
    private final OffHeapStoreProvider offHeapStores;
    private final Path persistenceDir;
    private final PersistenceSync persistenceSync;
    private final Duration persistenceSyncInterval;
    private final Duration persistenceRecoveryTimeout;
    private final long persistenceLogBytes;
    private final Path backupDir;
    private final int maxMessageBytes;
    private final Map<String, MapConfig> maps;
    /// Policy applied on the client side of a named binary store.
    public interface StoragePolicy {
        StoragePolicy DEFAULT = new StoragePolicy() {};

        default boolean encrypted() {
            return false;
        }

        default boolean deduplicated() {
            return true;
        }
    }

    /// Typed keys are owned by the service that defines their meaning and validation.
    public static final class Option<T> {
        private final T fallback;
        private final java.util.function.Consumer<T> check;

        public Option(T fallback, java.util.function.Consumer<T> check) {
            this.fallback = fallback;
            this.check = Objects.requireNonNull(check);
        }

        // Values are paired with the same typed key in Builder.option.
        @SuppressWarnings("unchecked")
        private T lookup(Map<Option<?>, Object> values) {
            return (T) values.getOrDefault(this, fallback);
        }
    }

    /// Trusted service settings loaded when a builder reads an environment.
    /// Implementations must not retain the environment, which can include secrets.
    public interface ServiceEnvironment {
        void configure(Builder builder, Map<String, String> environment);
    }

    /// An immutable snapshot of the installed services’ typed settings.
    public static final class Options {
        private final Map<Option<?>, Object> values;

        private Options(Map<Option<?>, Object> values) {
            this.values = Map.copyOf(values);
        }

        public <T> T get(Option<T> key) {
            return key.lookup(values);
        }
    }

    private final Options options;

    public Options options() {
        return options;
    }

    private final Map<String, StoragePolicy> storagePolicies;
    private final KeyProvider keyProvider;
    private final TlsConfig tls;
    private final SecretKey clusterSecret;
    private final Path trustDirectory;
    private final int cpMemberCount;
    private final List<String> cpVoters;
    private final int cpSnapshotEntries;
    private final Duration cpSessionTtl;

    private LegioConfig(Builder b) {
        this.clusterName = b.clusterName;
        this.insecure = b.insecure;
        this.bindAddress = b.bindAddress != null
                ? b.bindAddress
                : b.clusterSecret != null || b.tls != null || b.insecure ? ANY_ADDRESS : LOOPBACK_ADDRESS;
        this.port = b.port;
        this.portAutoIncrement = b.portAutoIncrement;
        this.publicAddress = b.publicAddress;
        this.seeds = List.copyOf(b.seeds);
        this.multicast = b.multicast != null ? b.multicast : b.seeds.isEmpty();
        this.multicastGroup = b.multicastGroup;
        this.multicastPort = b.multicastPort;
        this.backupCount = b.backupCount;
        this.partitionCount = b.partitionCount;
        this.liteMember = b.liteMember;
        this.topology = b.topology;
        this.nodeId = b.nodeId;
        this.baselineDelay = b.baselineDelay;
        this.dataDir = b.dataDir;
        this.persistIdentity = b.persistIdentity;
        this.computeWorker = b.computeWorker;
        this.taskConcurrency = b.taskConcurrency;
        this.probeInterval = b.probeInterval;
        this.probeTimeout = b.probeTimeout;
        this.indirectProbes = b.indirectProbes;
        this.suspicionTimeout = b.suspicionTimeout;
        this.antiEntropyInterval = b.antiEntropyInterval;
        this.syncInterval = b.syncInterval;
        this.joinWait = b.joinWait;
        this.callTimeout = b.callTimeout;
        this.operationTimeout = b.operationTimeout;
        this.tombstoneTtl = b.tombstoneTtl;
        this.maxClockDrift = b.maxClockDrift;
        this.banner = b.banner;
        this.mapTracer = b.mapTracer;
        this.protocolVersion = b.protocolVersion;
        this.transportFactory = b.transportFactory;
        this.discoveries = List.copyOf(b.discoveries);
        this.services = List.copyOf(b.services);
        this.serializer = b.serializer;
        this.typeSerializers = List.copyOf(b.typeSerializers);
        this.registeredTypes = Collections.unmodifiableMap(new LinkedHashMap<>(b.registeredTypes));
        this.javaSerialization = b.javaSerialization == null || b.javaSerialization;
        this.javaSerializationAllow = List.copyOf(b.javaSerializationAllow);
        this.clock = b.clock;
        this.partitionStore = b.partitionStore;
        this.fileStorage = b.fileStorage;
        this.fileStorageDir = b.fileStorageDir;
        this.fileStorageMaxBytes =
                b.fileStorageMaxBytes != null ? b.fileStorageMaxBytes : defaultFileStorageMaxBytes(b.fileStorage);
        this.fileMinCopies = b.fileMinCopies;
        this.fileStorageSync = b.fileStorageSync;
        this.fileStorageScrubRate = b.fileStorageScrubRate;
        this.blockStore = b.blockStore;
        this.persistentMaps = List.copyOf(b.persistentMaps);
        this.offHeapMaps = List.copyOf(b.offHeapMaps);
        this.offHeapMaxBytes = b.offHeapMaxBytes;
        this.offHeapStores = b.offHeapStores;
        this.persistenceDir = b.persistenceDir;
        this.backupDir = b.backupDir;
        this.persistenceSync = b.persistenceSync;
        this.persistenceSyncInterval = b.persistenceSyncInterval;
        this.persistenceRecoveryTimeout = b.persistenceRecoveryTimeout;
        this.persistenceLogBytes = b.persistenceLogBytes;
        this.maxMessageBytes = b.maxMessageBytes;
        this.maps = Map.copyOf(b.maps);
        this.options = new Options(b.options);
        this.storagePolicies = Map.copyOf(b.storagePolicies);
        this.keyProvider = b.keyProvider;
        this.tls = b.tls;
        this.trustDirectory = b.trustDirectory;
        this.clusterSecret = b.clusterSecret;
        this.cpMemberCount = b.cpMemberCount;
        this.cpVoters = b.cpVoters;
        this.cpSnapshotEntries = b.cpSnapshotEntries;
        this.cpSessionTtl = b.cpSessionTtl;
    }

    /// Defaults, overridden by the `LEGIO_*` environment variables.
    ///
    /// @return a configuration combining defaults and the current process environment
    public static LegioConfig fromEnvironment() {
        return builder().environment(System.getenv()).build();
    }

    /// Defaults only; the environment is ignored unless [Builder#environment(Map)] is called.
    ///
    /// @return a new builder using defaults, without reading the environment
    public static Builder builder() {
        return new Builder();
    }

    /// {@return the name peers must share to join this cluster}
    public String clusterName() {
        return clusterName;
    }

    /// {@return address the cluster port listens on: the one set, else all interfaces when node links are
    /// protected (cluster secret or TLS) or {@link #insecure()}, else loopback only} See {@link
    /// Builder#bindAddress(String)}.
    public String bindAddress() {
        return bindAddress;
    }

    /// {@return whether node links are authenticated: a cluster secret or TLS is set}
    public boolean nodeLinksAuthenticated() {
        return clusterSecret != null || tls != null;
    }

    /// {@return whether this node may listen beyond loopback without a cluster secret nor TLS; see {@link
    /// Builder#insecure(boolean)}}
    public boolean insecure() {
        return insecure;
    }

    /// {@return the first TCP port to try} For the bound port after startup, see {@link
    /// LegioNode#localMember()}.
    public int port() {
        return port;
    }

    /// {@return whether startup may try higher TCP ports if the configured port is occupied}
    public boolean portAutoIncrement() {
        return portAutoIncrement;
    }
    /// {@return address announced to the other nodes; {@code null} means detected at start}
    public String publicAddress() {
        return publicAddress;
    }

    /// {@return the configured contact addresses used to discover peers, in {@code host[:port]} form}
    public List<String> seeds() {
        return seeds;
    }

    /// {@return whether this member uses multicast discovery in addition to any explicit contacts}
    public boolean multicast() {
        return multicast;
    }

    /// {@return the group address used for multicast discovery when enabled}
    public String multicastGroup() {
        return multicastGroup;
    }

    /// {@return the UDP port used for multicast discovery}
    public int multicastPort() {
        return multicastPort;
    }

    /// {@return the requested number of backup copies per partition, excluding the primary}
    public int backupCount() {
        return backupCount;
    }

    /// {@return the number of logical partitions shared by the cluster's data members}
    public int partitionCount() {
        return partitionCount;
    }
    /// {@return where this node runs, for the placement of copies; see {@link Builder#topology(Topology)}}
    public Topology topology() {
        return topology;
    }

    /// True: this node never holds a partition; see [Builder#liteMember(boolean)].
    ///
    /// @return whether this member participates without owning data
    public boolean liteMember() {
        return liteMember;
    }

    /// {@return fixed id of this node; {@code null}: kept in {@link #dataDir()}} See {@link
    /// Builder#nodeId(String)}.
    public String nodeId() {
        return nodeId;
    }

    /// {@return where the node keeps its identity; {@code null}: the default directory} See {@link
    /// Builder#dataDir(Path)}.
    public Path dataDir() {
        return dataDir;
    }

    /// {@return how long to reserve a missing owner's place after a departure} Zero disables reservations.
    public Duration baselineDelay() {
        return baselineDelay;
    }

    /// False: a new id at each start. See [Builder#persistIdentity(boolean)].
    ///
    /// @return whether to keep this member's identity across restarts
    public boolean persistIdentity() {
        return persistIdentity;
    }

    /// Whether this member accepts compute and Dataset tasks when those services are enabled.
    public boolean computeWorker() {
        return computeWorker;
    }

    /// {@return tasks running at once on this node; see {@link Builder#taskConcurrency(int)}}
    public int taskConcurrency() {
        return taskConcurrency;
    }

    /// {@return the time between successive membership probes from this member}
    public Duration probeInterval() {
        return probeInterval;
    }

    /// {@return how long a direct probe waits before asking other members to try}
    public Duration probeTimeout() {
        return probeTimeout;
    }

    /// {@return the number of peers asked to check an unresponsive member} Zero disables indirect probes.
    public int indirectProbes() {
        return indirectProbes;
    }

    /// {@return how long a suspect member has to refute the suspicion before being declared dead}
    public Duration suspicionTimeout() {
        return suspicionTimeout;
    }

    /// {@return delay between partition comparisons} Zero disables background repair.
    public Duration antiEntropyInterval() {
        return antiEntropyInterval;
    }

    /// {@return the interval between full membership exchanges with a random peer}
    public Duration syncInterval() {
        return syncInterval;
    }

    /// {@return how long multicast discovery listens before the first join attempt}
    public Duration joinWait() {
        return joinWait;
    }

    /// {@return the timeout for a single call to a remote member}
    public Duration callTimeout() {
        return callTimeout;
    }

    /// {@return the overall time budget for a map operation, including retries}
    public Duration operationTimeout() {
        return operationTimeout;
    }

    /// {@return how long a removal marker protects against older copies reappearing after a partition
    /// heals}
    public Duration tombstoneTtl() {
        return tombstoneTtl;
    }

    /// {@return how far ahead a remote clock may be for its timestamp to be followed}
    public Duration maxClockDrift() {
        return maxClockDrift;
    }

    /// {@return whether the startup banner is enabled}
    public boolean banner() {
        return banner;
    }
    /// {@return optional tracer for single-key operations}
    public MapTracer mapTracer() {
        return mapTracer;
    }

    /// `null`: TCP.
    ///
    /// @return the configured transport factory, or `null` for TCP
    public TransportFactory transportFactory() {
        return transportFactory;
    }

    /// {@return the highest TCP frame version offered during connection negotiation}
    public int protocolVersion() {
        return protocolVersion;
    }
    /// Asked in addition to seeds and multicast.
    ///
    /// @return the additional discovery mechanisms queried at join time
    public List<Discovery> discoveries() {
        return discoveries;
    }

    /// Explicitly enabled member services. Empty by default.
    public List<Capability> services() {
        return services;
    }
    /// `null`: the built-in compact format, with [#typeSerializers()], [#registeredTypes()] and
    /// [#javaSerialization()].
    ///
    /// @return the selected codec, or `null` for the built-in serializer
    public Serializer serializer() {
        return serializer;
    }
    /// {@return application types written by their own serializer; see {@link Builder#typeSerializer}}
    public List<TypeSerializer<?>> typeSerializers() {
        return typeSerializers;
    }
    /// {@return records and enums written with a type id instead of their class name; see {@link
    /// Builder#registerType}}
    public Map<Class<?>, Integer> registeredTypes() {
        return registeredTypes;
    }
    /// {@return whether Serializable values without a compact form use Java serialization (default true)}
    public boolean javaSerialization() {
        return javaSerialization;
    }
    /// {@return classes and patterns Java deserialization accepts besides the JDK, Legio and deployed
    /// applications; see {@link Builder#javaSerializationAllow(String...)}}
    public List<String> javaSerializationAllow() {
        return javaSerializationAllow;
    }
    /// `null`: the machine's clock.
    ///
    /// @return the custom clock, or `null` for the machine clock
    public Clock clock() {
        return clock;
    }
    /// Creates a node's store from the partition count; `null`: in memory.
    ///
    /// @return the partition store factory, or `null` for the default
    public IntFunction<PartitionStore> partitionStore() {
        return partitionStore;
    }
    /// {@return where file blocks are kept; see {@link Builder#fileStorage(FileStorage)}}
    public FileStorage fileStorage() {
        return fileStorage;
    }

    /// {@return directory of the blocks on disk; {@code null}: {@code <data dir>/blocks}} See {@link
    /// Builder#fileStorageDir(Path)}.
    public Path fileStorageDir() {
        return fileStorageDir;
    }

    /// Most bytes of blocks this node keeps; [Long#MAX_VALUE]: no limit.
    ///
    /// @return the storage budget in bytes for local file blocks
    public long fileStorageMaxBytes() {
        return fileStorageMaxBytes;
    }

    /// Copies written before an upload is confirmed, 0: all that are possible; see
    /// [Builder#fileMinCopies(int)].
    ///
    /// @return the required number of file copies, or zero for all possible copies
    public int fileMinCopies() {
        return fileMinCopies;
    }

    /** Blocks on the heap leave half of it to the rest: maps, copies in transit, the application. */
    private static long defaultFileStorageMaxBytes(FileStorage storage) {
        return storage == FileStorage.MEMORY ? Runtime.getRuntime().maxMemory() / 2 : Long.MAX_VALUE;
    }

    /// {@return whether a block write returns only once synced to disk; see {@link
    /// Builder#fileStorageSync(boolean)}}
    public boolean fileStorageSync() {
        return fileStorageSync;
    }

    /// Bytes of blocks read back per second to find damaged ones; see
    /// [Builder#fileStorageScrubRate(long)].
    ///
    /// @return the verification budget in bytes per second
    public long fileStorageScrubRate() {
        return fileStorageScrubRate;
    }

    /// Creates this node's block store; `null`: the one [#fileStorage()] names.
    ///
    /// @return the custom block store factory, or `null` for the configured backend
    public Supplier<BlockStore> blockStore() {
        return blockStore;
    }

    /// {@return names and patterns of the maps kept on disk, besides those whose {@link
    /// MapConfig#persistent()} is set}
    public List<String> persistentMaps() {
        return persistentMaps;
    }

    /// Whether the entries of `map` are kept on disk across restarts: its [MapConfig#persistent()] is set,
    /// or it matches [#persistentMaps()]. Patterns never match the reserved maps Legio uses itself.
    ///
    /// @param map map name for which to resolve the storage policy
    /// @return whether the matching map is stored on disk
    public boolean persistent(String map) {
        return mapConfig(map).persistent() || matches(persistentMaps, map);
    }

    /** Whether {@code map} is one of {@code patterns}; a pattern never matches a reserved map. */
    private static boolean matches(List<String> patterns, String map) {
        for (String pattern : patterns) {
            boolean matches = pattern.endsWith("*")
                    ? !map.startsWith(RESERVED_MAP_PREFIX) && map.startsWith(pattern.substring(0, pattern.length() - 1))
                    : pattern.equals(map);
            if (matches) {
                return true;
            }
        }
        return false;
    }

    /// {@return names and patterns of the maps kept off-heap, besides those whose {@link
    /// MapConfig#storage()} says so}
    public List<String> offHeapMaps() {
        return offHeapMaps;
    }

    /// Whether data members keep the entries of `map` outside the heap: its [MapConfig#storage()] is
    /// [MapConfig.Storage#OFF_HEAP], or it matches [#offHeapMaps()]. Patterns never match the reserved
    /// maps Legio uses itself.
    ///
    /// @param map map name for which to resolve the storage policy
    /// @return whether the matching map uses native memory
    public boolean offHeap(String map) {
        return mapConfig(map).storage() == MapConfig.Storage.OFF_HEAP || matches(offHeapMaps, map);
    }

    /// Whether some map may be kept off-heap: a map setting or [#offHeapMaps()] asks for it.
    ///
    /// @return whether any map configuration requests off-heap storage
    public boolean offHeap() {
        return !offHeapMaps.isEmpty()
                || maps.values().stream().anyMatch(m -> m.storage() == MapConfig.Storage.OFF_HEAP);
    }

    /// Most native bytes of the off-heap maps on this member; [Long#MAX_VALUE]: no limit.
    ///
    /// @return the per-member native storage limit in bytes
    public long offHeapMaxBytes() {
        return offHeapMaxBytes;
    }

    /// Creates the store of the off-heap maps; `null`: the one found on the class or module path.
    ///
    /// @return the configured provider, or `null` for service discovery
    public OffHeapStoreProvider offHeapStores() {
        return offHeapStores;
    }

    /// {@return whether some map may be persistent: a map setting or {@link #persistentMaps()} asks for
    /// it}
    public boolean persistence() {
        return !persistentMaps.isEmpty() || maps.values().stream().anyMatch(MapConfig::persistent);
    }

    /// {@return directory of the backups taken or restored by name; {@code null}: none} See {@link
    /// Builder#backupDir}.
    public Path backupDir() {
        return backupDir;
    }

    /// {@return directory of the journals and snapshots; {@code null}: {@code <data dir>/maps}} See {@link
    /// Builder#persistenceDir}.
    public Path persistenceDir() {
        return persistenceDir;
    }

    /// {@return when a change of a persistent map is on the disk; see {@link Builder#persistenceSync}}
    public PersistenceSync persistenceSync() {
        return persistenceSync;
    }

    /// {@return sync period with {@link PersistenceSync#INTERVAL}}
    public Duration persistenceSyncInterval() {
        return persistenceSyncInterval;
    }

    /// {@return how long a restarting member waits for the members it ran with; see {@link
    /// Builder#persistenceRecoveryTimeout}}
    public Duration persistenceRecoveryTimeout() {
        return persistenceRecoveryTimeout;
    }

    /// {@return journal bytes of a partition that trigger its snapshot; see {@link
    /// Builder#persistenceLogBytes}}
    public long persistenceLogBytes() {
        return persistenceLogBytes;
    }

    /// {@return largest message between members, in bytes; see {@link Builder#maxMessageBytes(long)}}
    public int maxMessageBytes() {
        return maxMessageBytes;
    }

    /// {@return the per-map settings as given, by name or pattern}
    public Map<String, MapConfig> maps() {
        return maps;
    }

    /// Settings of the map `name`: those given for that exact name, else those of the longest matching
    /// pattern ending with `*`, else [MapConfig#DEFAULT]. Patterns never match the reserved maps Legio
    /// uses itself (names starting with {@value #RESERVED_MAP_PREFIX}, such as the file store's): a `"*"`
    /// time to live or size limit must not drop their entries.
    ///
    /// @param name map name or name pattern to configure
    /// @return the effective map policy for this name
    public MapConfig mapConfig(String name) {
        if (!maps.containsKey(name) && name.startsWith(RESERVED_MAP_PREFIX)) {
            return MapConfig.DEFAULT;
        }
        return match(maps, name, MapConfig.DEFAULT);
    }

    /// {@return the per-tree settings as given, by name or pattern}
    public Map<String, StoragePolicy> storagePolicies() {
        return storagePolicies;
    }

    /// Settings of the file tree `name`: those given for that exact name, else those of the longest
    /// matching pattern ending with `*`, else [StoragePolicy#DEFAULT].
    ///
    /// @param name file tree name to resolve
    /// @return the effective file tree policy for this name
    public StoragePolicy storagePolicy(String name) {
        return match(storagePolicies, name, StoragePolicy.DEFAULT);
    }

    /// {@return the keys of encrypted maps and file trees in this JVM; {@code null} when none is set}
    public KeyProvider keyProvider() {
        return keyProvider;
    }

    /// {@return the managed member profile directory, or null for independently configured members}
    public Path trustDirectory() {
        return trustDirectory;
    }

    /// {@return mutual TLS between nodes; {@code null}: plaintext} See {@link Builder#tls(TlsConfig)}.
    public TlsConfig tls() {
        return tls;
    }

    /// {@return the HMAC-SHA256 key made of the cluster secret, which every node must hold to join; {@code
    /// null} when none is set} See {@link Builder#clusterSecret(String)}.
    public SecretKey clusterSecret() {
        return clusterSecret;
    }

    /** The value for {@code name} exactly, else for its longest matching {@code *} pattern, else {@code otherwise}. */
    private static <T> T match(Map<String, T> settings, String name, T otherwise) {
        T exact = settings.get(name);
        if (exact != null) {
            return exact;
        }
        String best = null;
        for (String pattern : settings.keySet()) {
            if (pattern.endsWith("*")
                    && name.startsWith(pattern.substring(0, pattern.length() - 1))
                    && (best == null || pattern.length() > best.length())) {
                best = pattern;
            }
        }
        return best == null ? otherwise : settings.get(best);
    }

    /**
     * Configures one member. Start with {@link LegioConfig#builder()} and pass the result of {@link #build()}
     * to {@link LegioNode#start(LegioConfig)}.
     */
    public static final class Builder {
        private String clusterName = "legio";
        private String bindAddress;
        private boolean insecure;
        private int port = DEFAULT_PORT;
        private boolean portAutoIncrement = true;
        private String publicAddress;
        private final List<String> seeds = new ArrayList<>();
        private Boolean multicast;
        private String multicastGroup = "239.255.76.73";
        private int multicastPort = 54327;
        private int backupCount = 1;
        private int partitionCount = 271;
        private boolean liteMember;
        private Topology topology = Topology.NONE;
        private String nodeId;
        private Duration baselineDelay = Duration.ZERO;
        private Path dataDir;
        private boolean persistIdentity = true;
        private boolean computeWorker = true;
        private int taskConcurrency = Runtime.getRuntime().availableProcessors();
        private Duration probeInterval = Duration.ofSeconds(1);
        private Duration probeTimeout = Duration.ofMillis(500);
        private int indirectProbes = 3;
        private Duration suspicionTimeout = Duration.ofSeconds(5);
        private Duration antiEntropyInterval = Duration.ofSeconds(30);
        private Duration syncInterval = Duration.ofSeconds(5);
        private Duration joinWait = Duration.ofSeconds(2);
        private Duration callTimeout = Duration.ofSeconds(5);
        private Duration operationTimeout = Duration.ofSeconds(20);
        private Duration tombstoneTtl = Duration.ofMinutes(10);
        private Duration maxClockDrift = Duration.ofMinutes(1);
        private boolean banner = true;
        private MapTracer mapTracer;
        private int protocolVersion = 2;
        private TransportFactory transportFactory;
        private final List<Discovery> discoveries = new ArrayList<>();
        private final List<Capability> services = new ArrayList<>();
        private Serializer serializer;
        private final List<TypeSerializer<?>> typeSerializers = new ArrayList<>();
        private final Map<Class<?>, Integer> registeredTypes = new LinkedHashMap<>();
        private final Map<Integer, Class<?>> typeIds = new HashMap<>();
        private Boolean javaSerialization;
        private final List<String> javaSerializationAllow = new ArrayList<>();
        private Clock clock;
        private IntFunction<PartitionStore> partitionStore;
        private FileStorage fileStorage = FileStorage.MEMORY;
        private Path fileStorageDir;
        private Long fileStorageMaxBytes; // null: the default of the storage
        private int fileMinCopies;
        private boolean fileStorageSync = true;
        private long fileStorageScrubRate = 8L << 20;
        private Supplier<BlockStore> blockStore;
        private final List<String> persistentMaps = new ArrayList<>();
        private final List<String> offHeapMaps = new ArrayList<>();
        private long offHeapMaxBytes = Long.MAX_VALUE;
        private OffHeapStoreProvider offHeapStores;
        private Path persistenceDir;
        private PersistenceSync persistenceSync = PersistenceSync.INTERVAL;
        private Duration persistenceSyncInterval = Duration.ofMillis(100);
        private Duration persistenceRecoveryTimeout = Duration.ofMinutes(5);
        private long persistenceLogBytes = 8L << 20;
        private Path backupDir;
        private int maxMessageBytes = TransportFactory.Settings.DEFAULT_MESSAGE_BYTES;
        private final Map<String, MapConfig> maps = new LinkedHashMap<>();
        private final Map<Option<?>, Object> options = new LinkedHashMap<>();

        /// Validates and records an immutable value under a service-defined key.
        public <T> Builder option(Option<T> key, T value) {
            key.check.accept(Objects.requireNonNull(value));
            options.put(key, value);
            return this;
        }

        public <T> T option(Option<T> key) {
            return key.lookup(options);
        }

        private final Map<String, StoragePolicy> storagePolicies = new LinkedHashMap<>();
        private KeyProvider keyProvider;
        private TlsConfig tls;
        private SecretKey clusterSecret;
        private Path trustDirectory;
        private int cpMemberCount;
        private List<String> cpVoters = List.of();
        private int cpSnapshotEntries = 10_000;
        private Duration cpSessionTtl = Duration.ofSeconds(30);

        private Builder() {}

        /// Enables a local service and its dependencies. The exact provider must be installed.
        public Builder service(Capability capability) {
            services.add(Objects.requireNonNull(capability));
            return this;
        }

        /// Applies the `LEGIO_*` entries of `env`; other entries are ignored.
        ///
        /// @param env source of environment variables, typically `System.getenv()`
        /// @return this builder for chaining
        public Builder environment(Map<String, String> env) {
            ifSet(env, "LEGIO_CLUSTER_NAME", this::clusterName);
            ifSet(env, "LEGIO_BIND_ADDRESS", this::bindAddress);
            ifSet(env, "LEGIO_INSECURE", v -> insecure(booleanOf("LEGIO_INSECURE", v)));
            ifSet(env, "LEGIO_PORT", v -> port(Integer.parseInt(v)));
            ifSet(env, "LEGIO_PUBLIC_ADDRESS", this::publicAddress);
            ifSet(env, "LEGIO_SEEDS", v -> seeds(v.split(",")));
            ifSet(env, "LEGIO_MULTICAST", v -> multicast(booleanOf("LEGIO_MULTICAST", v)));
            ifSet(env, "LEGIO_MULTICAST_GROUP", v -> multicastGroup = v);
            ifSet(env, "LEGIO_MULTICAST_PORT", v -> multicastPort = Integer.parseInt(v));
            ifSet(env, "LEGIO_BACKUP_COUNT", v -> backupCount(Integer.parseInt(v)));
            ifSet(env, "LEGIO_PARTITION_COUNT", v -> partitionCount(Integer.parseInt(v)));
            ifSet(env, "LEGIO_LITE_MEMBER", v -> liteMember(booleanOf("LEGIO_LITE_MEMBER", v)));
            ifSet(env, "LEGIO_ZONE", v -> topology(topology.withZone(v.strip())));
            ifSet(env, "LEGIO_RACK", v -> topology(topology.withRack(v.strip())));
            ifSet(env, "LEGIO_HOST", v -> topology(topology.withHost(v.strip())));
            ifSet(env, "LEGIO_TASK_CONCURRENCY", v -> taskConcurrency(Integer.parseInt(v)));
            ifSet(env, "LEGIO_PROBE_INTERVAL_MS", v -> probeInterval(Duration.ofMillis(Long.parseLong(v))));
            ifSet(env, "LEGIO_PROBE_TIMEOUT_MS", v -> probeTimeout(Duration.ofMillis(Long.parseLong(v))));
            ifSet(env, "LEGIO_INDIRECT_PROBES", v -> indirectProbes(Integer.parseInt(v)));
            ifSet(env, "LEGIO_SUSPICION_TIMEOUT_MS", v -> suspicionTimeout(Duration.ofMillis(Long.parseLong(v))));
            ifSet(
                    env,
                    "LEGIO_ANTI_ENTROPY_INTERVAL_MS",
                    v -> antiEntropyInterval(Duration.ofMillis(Long.parseLong(v))));
            ifSet(env, "LEGIO_SYNC_INTERVAL_MS", v -> syncInterval(Duration.ofMillis(Long.parseLong(v))));
            ifSet(env, "LEGIO_BANNER", v -> banner(booleanOf("LEGIO_BANNER", v)));
            ifSet(env, "LEGIO_JAVA_SERIALIZATION", v -> javaSerialization(booleanOf("LEGIO_JAVA_SERIALIZATION", v)));
            ifSet(
                    env,
                    "LEGIO_JAVA_SERIALIZATION_ALLOW",
                    v -> javaSerializationAllow(java.util.Arrays.stream(v.split(","))
                            .map(String::strip)
                            .filter(n -> !n.isEmpty())
                            .toArray(String[]::new)));
            ifSet(env, "LEGIO_KEY_CURRENT", v -> keyProvider(KeyProvider.fromEnvironment(env)));
            TlsConfig stores = TlsConfig.fromEnvironment(env);
            if (stores != null) tls(stores);
            ifSet(env, "LEGIO_CLUSTER_SECRET", this::clusterSecret);
            ifSet(env, "LEGIO_PROTOCOL_VERSION", v -> protocolVersion(Integer.parseInt(v)));
            ifSet(env, "LEGIO_BASELINE_DELAY_MS", v -> baselineDelay(Duration.ofMillis(Long.parseLong(v))));
            ifSet(env, "LEGIO_DATA_DIR", v -> dataDir(Path.of(v)));
            ifSet(env, "LEGIO_NODE_ID", this::nodeId);
            ifSet(env, "LEGIO_PERSIST_IDENTITY", v -> persistIdentity(booleanOf("LEGIO_PERSIST_IDENTITY", v)));
            ifSet(env, "LEGIO_FILES_STORE", v -> fileStorage(fileStorageOf(v)));
            ifSet(env, "LEGIO_FILES_DIR", v -> fileStorageDir(Path.of(v)));
            ifSet(env, "LEGIO_FILES_MAX_BYTES", v -> fileStorageMaxBytes(bytesOf(v)));
            ifSet(env, "LEGIO_FILES_MIN_COPIES", v -> fileMinCopies(Integer.parseInt(v.trim())));
            ifSet(env, "LEGIO_FILES_SYNC", v -> fileStorageSync(booleanOf("LEGIO_FILES_SYNC", v)));
            ifSet(
                    env,
                    "LEGIO_FILES_SCRUB_RATE",
                    v -> fileStorageScrubRate(v.trim().equals("0") ? 0 : bytesOf(v)));
            ifSet(env, "LEGIO_PERSISTENT_MAPS", v -> persistentMaps(namesOf(v)));
            ifSet(env, "LEGIO_OFFHEAP_MAPS", v -> offHeapMaps(namesOf(v)));
            ifSet(env, "LEGIO_OFFHEAP_MAX_BYTES", v -> offHeapMaxBytes(bytesOf(v)));
            ifSet(env, "LEGIO_PERSISTENCE_DIR", v -> persistenceDir(Path.of(v)));
            ifSet(env, "LEGIO_PERSISTENCE_SYNC", v -> persistenceSync(persistenceSyncOf(v)));
            ifSet(
                    env,
                    "LEGIO_PERSISTENCE_SYNC_INTERVAL_MS",
                    v -> persistenceSyncInterval(Duration.ofMillis(Long.parseLong(v))));
            ifSet(
                    env,
                    "LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS",
                    v -> persistenceRecoveryTimeout(Duration.ofMillis(Long.parseLong(v))));
            ifSet(env, "LEGIO_PERSISTENCE_LOG_BYTES", v -> persistenceLogBytes(bytesOf(v)));
            ifSet(env, "LEGIO_BACKUP_DIR", v -> backupDir(Path.of(v)));
            ifSet(env, "LEGIO_MAX_MESSAGE_BYTES", v -> maxMessageBytes(bytesOf(v)));
            for (var extension : java.util.ServiceLoader.load(ServiceEnvironment.class)) extension.configure(this, env);
            ifSet(env, "LEGIO_CP_MEMBERS", v -> cpMemberCount(Integer.parseInt(v.strip())));
            ifSet(env, "LEGIO_CP_VOTERS", v -> {
                String count = env.get("LEGIO_CP_MEMBERS");
                if (count != null && !count.isBlank())
                    throw new IllegalArgumentException("Set LEGIO_CP_MEMBERS or LEGIO_CP_VOTERS, not both");
                cpVoters(namesOf(v));
            });
            ifSet(env, "LEGIO_CP_SNAPSHOT_ENTRIES", v -> cpSnapshotEntries(Integer.parseInt(v.strip())));
            String path = env.get("LEGIO_TRUST_DIR");
            if (path != null) {
                if (path.isBlank()) throw new IllegalArgumentException("Empty LEGIO_TRUST_DIR");
                trustedNode(Path.of(path));
            }
            ifSet(env, "LEGIO_CP_SESSION_TTL_MS", v -> cpSessionTtl(Duration.ofMillis(Long.parseLong(v))));
            return this;
        }

        /// Reads the boolean environment variable `name`: `true` or `false`, case ignored. Any other
        /// spelling (`1`, `yes`, `on`…) is refused rather than guessed, so a setting is never silently
        /// read as its opposite.
        ///
        /// @param name environment variable to identify in an error message
        /// @param value text representing a true or false setting
        /// @return the parsed boolean
        /// @throws IllegalArgumentException naming the variable, for any other value
        public static boolean booleanOf(String name, String value) {
            String v = value.strip();
            if (v.equalsIgnoreCase("true")) return true;
            if (v.equalsIgnoreCase("false")) return false;
            throw new IllegalArgumentException(name + " is true or false, not '" + v + "'");
        }

        /** The names of a comma-separated list, without blanks. */
        private static String[] namesOf(String v) {
            return java.util.Arrays.stream(v.split(","))
                    .map(String::strip)
                    .filter(n -> !n.isEmpty())
                    .toArray(String[]::new);
        }

        private static PersistenceSync persistenceSyncOf(String v) {
            return switch (v.toLowerCase(java.util.Locale.ROOT)) {
                case "always" -> PersistenceSync.ALWAYS;
                case "interval" -> PersistenceSync.INTERVAL;
                case "none" -> PersistenceSync.NONE;
                default ->
                    throw new IllegalArgumentException("LEGIO_PERSISTENCE_SYNC is always, interval or none: " + v);
            };
        }

        private static FileStorage fileStorageOf(String v) {
            return switch (v.toLowerCase(java.util.Locale.ROOT)) {
                case "memory" -> FileStorage.MEMORY;
                case "disk" -> FileStorage.DISK;
                default -> throw new IllegalArgumentException("LEGIO_FILES_STORE is memory or disk: " + v);
            };
        }

        /** {@code 123}, or with a {@code k}, {@code m}, {@code g} or {@code t} suffix (powers of 1024). */
        public static long bytesOf(String v) {
            String text = v.trim().toLowerCase(java.util.Locale.ROOT);
            int shift = switch (text.isEmpty() ? ' ' : text.charAt(text.length() - 1)) {
                case 'k' -> 10;
                case 'm' -> 20;
                case 'g' -> 30;
                case 't' -> 40;
                default -> 0;
            };
            long number = Long.parseLong(
                    shift == 0 ? text : text.substring(0, text.length() - 1).trim());
            if (number <= 0 || number > Long.MAX_VALUE >> shift) {
                throw new IllegalArgumentException("Not a positive size in bytes: " + v);
            }
            return number << shift;
        }

        /**
         * Gives the trimmed value of {@code name}, when set and not blank, to {@code setter}. An
         * invalid value fails with an {@link IllegalArgumentException} that names the variable.
         */
        public static void ifSet(Map<String, String> env, String name, java.util.function.Consumer<String> setter) {
            String value = env.get(name);
            if (value != null && !value.isBlank()) {
                try {
                    setter.accept(value.trim());
                } catch (IllegalArgumentException | NullPointerException | ArithmeticException e) {
                    String message = String.valueOf(e.getMessage());
                    if (message.contains("LEGIO_")) throw e;
                    throw new IllegalArgumentException(name + ": " + message, e);
                }
            }
        }

        /// Selects the cluster to join or create (default `legio`). Use the same name on every member. A
        /// name alone does not authenticate peers.
        ///
        /// @param v name shared by all members that should discover one another
        /// @return this builder for chaining
        public Builder clusterName(String v) {
            clusterName = Objects.requireNonNull(v);
            return this;
        }

        /// Address the cluster port listens on, `0.0.0.0` for all interfaces. Unset, all
        /// interfaces when node links are protected ([#clusterSecret(String)] or [#tls])
        /// or [#insecure(boolean)] is on, otherwise loopback only (`127.0.0.1`): nodes
        /// of one machine still form a cluster, other machines cannot reach it.
        ///
        /// A node without cluster secret nor TLS refuses to start when it would listen, announce
        /// itself or look for seeds beyond loopback, unless [#insecure(boolean)] is on: any host
        /// that reaches its port could join the cluster and run code on it.
        ///
        /// @param v local IP address or interface name to bind
        /// @return this builder for chaining
        public Builder bindAddress(String v) {
            bindAddress = Objects.requireNonNull(v);
            return this;
        }

        /// Lets a node without cluster secret nor TLS listen beyond loopback (default `false`).
        /// **Any host that reaches the cluster port can then join the cluster, read and change every map
        /// and run code on this node.** Only for a network where every host is trusted; the node logs a
        /// warning at start. Prefer [#clusterSecret(String)] with [#tls].
        ///
        /// @param v whether to permit unauthenticated access beyond loopback
        /// @return this builder for chaining
        public Builder insecure(boolean v) {
            insecure = v;
            return this;
        }

        /// Sets the first TCP port to try (1 through 65535, default 5701). Use {@link
        /// #portAutoIncrement(boolean) portAutoIncrement(false)} to require this exact port.
        ///
        /// @param v preferred TCP port in the range 1 to 65535
        /// @return this builder for chaining
        public Builder port(int v) {
            port = v;
            return this;
        }

        /// Allows startup to try up to 100 higher ports if the requested TCP port is busy. Enabled by
        /// default for running several members on one host.
        ///
        /// @param v whether to try higher ports when the preferred one is occupied
        /// @return this builder for chaining
        public Builder portAutoIncrement(boolean v) {
            portAutoIncrement = v;
            return this;
        }

        /// Host name or IP address advertised to peers, as accepted by [Member].
        ///
        /// @param v reachable host name or IP address to announce to peers
        /// @return this builder for chaining
        public Builder publicAddress(String v) {
            if (v != null) Member.checkHost(v);
            publicAddress = v;
            return this;
        }

        /// Adds `host[:port]` entries; a missing port means 5701 to 5703.
        ///
        /// ```java
        /// var config = LegioConfig.builder().seeds("127.0.0.1:5701").port(5702).build();
        /// ```
        ///
        /// @param v initial contacts in `host` or `host:port` form
        /// @return this builder for chaining
        public Builder seeds(String... v) {
            Arrays.stream(v).map(String::trim).filter(s -> !s.isEmpty()).forEach(seeds::add);
            return this;
        }

        /// Enables or disables multicast discovery explicitly. By default, configuring seeds disables
        /// multicast. Use `multicast(false)` for an isolated demo without other discovery sources.
        ///
        /// @param v whether to use multicast even when explicit seeds are configured
        /// @return this builder for chaining
        public Builder multicast(boolean v) {
            multicast = v;
            return this;
        }

        /// Enables multicast discovery on the given group address and UDP port. Members using this
        /// discovery method must listen on the same group and port.
        ///
        /// @param group multicast group shared by discovering members
        /// @param port UDP discovery port from 1 to 65535
        /// @return this builder for chaining
        public Builder multicast(String group, int port) {
            multicast = true;
            multicastGroup = Objects.requireNonNull(group);
            multicastPort = port;
            return this;
        }

        /// Requests this many backups per partition in addition to its primary (default one). Two data
        /// members are needed for one backup. Zero leaves only the primary.
        ///
        /// @param v non-negative number of replicas in addition to the primary
        /// @return this builder for chaining
        public Builder backupCount(int v) {
            backupCount = v;
            return this;
        }

        /// Sets the positive number of logical partitions (default 271). Use the same count on all members
        /// of the cluster.
        ///
        /// @param v positive partition count shared by every member
        /// @return this builder for chaining
        public Builder partitionCount(int v) {
            partitionCount = v;
            return this;
        }
        /// `true` makes this node a lite member (default `false`): it joins the cluster and sends each
        /// operation straight to the key's owner, but holds no partition, so starting or stopping it moves
        /// no data. Suits an application that restarts often and keeps its data on data members. A cluster
        /// needs at least one data member: with lite members only, every map operation fails after
        /// `operationTimeout`.
        ///
        /// @param v whether to join without owning partitions. Services are configured independently.
        /// @return this builder for chaining
        public Builder liteMember(boolean v) {
            liteMember = v;
            return this;
        }

        /// Where this node runs: zone, rack and host (default [Topology#NONE]). The copies of a partition
        /// then go to distinct hosts, racks and zones as far as the data members allow, so that losing one
        /// machine, rack or zone keeps a copy of each partition (with `backupCount >= 1` and at least two
        /// of them). Placement uses the topology only once every data member declares one;
        /// [ClusterInfo#placement()] tells whether it does. Changing it moves partition copies, like
        /// adding a member. Travels as the reserved member attribute `legio.topology`.
        ///
        /// @param v zone, rack and host used to separate copies
        /// @return this builder for chaining
        public Builder topology(Topology v) {
            topology = Objects.requireNonNull(v);
            return this;
        }

        /// Where this node keeps what must survive a restart: its identity (file `node.id`).
        /// A node restarted on the same directory is the same member: it keeps its partitions (and
        /// catches their data up from the other copies) instead of moving data around as a new member
        /// would. The directory is locked while the node runs; a second node on it fails to start.
        ///
        /// Default: `<user.home>/.legio/<clusterName>/node-<n>`, the first slot no running
        /// node holds, so several nodes on one machine each keep their own identity; which slot a
        /// process takes depends on the order they start in. Set it explicitly (a mounted volume)
        /// when a process must find its own identity again whatever the start order.
        ///
        /// @param v private directory used to recover this member's identity
        /// @return this builder for chaining
        public Builder dataDir(Path v) {
            dataDir = Objects.requireNonNull(v);
            return this;
        }
        /// Reserve missing owners for this long from local failure detection or leave. Zero disables
        /// reservations.
        ///
        /// @param delay reservation period for a missing owner, or zero to reassign immediately
        /// @return this builder for chaining
        public Builder baselineDelay(Duration delay) {
            if (delay.isNegative()) throw new IllegalArgumentException("negative baseline delay");
            baselineDelay = delay;
            return this;
        }

        /// A fixed id for this node, instead of one drawn at the first start and kept in [#dataDir(Path)]:
        /// for instance the pod name of a Kubernetes StatefulSet. Nothing is written to disk. Two running
        /// nodes must never share an id. See [Member] for the format. Default: none.
        ///
        /// @param v unique identity of this member in the cluster
        /// @return this builder for chaining
        public Builder nodeId(String v) {
            Member.checkId(v);
            nodeId = v;
            return this;
        }

        /// `false`: a new id at each start and nothing written to disk, so a restarted process is a new
        /// member and its predecessor is declared dead (default `true`). Suits tests and short-lived
        /// processes. Ignored when [#nodeId(String)] is set.
        ///
        /// @param v whether to reuse the identity across restarts
        /// @return this builder for chaining
        public Builder persistIdentity(boolean v) {
            persistIdentity = v;
            return this;
        }

        /// Allow incoming tasks (default true). Set false to submit compute and Dataset
        /// work without advertising either service. Independent of partition ownership.
        ///
        /// @param enabled whether this member executes tasks
        /// @return this builder for chaining
        public Builder computeWorker(boolean enabled) {
            computeWorker = enabled;
            return this;
        }

        /// How many [ClusterExecutor] tasks run at once on this node (default: the number of processors).
        /// Each task runs on its own scheduler thread. This also applies to lite workers.
        ///
        /// @param v maximum number of tasks running concurrently on this member
        /// @return this builder for chaining
        public Builder taskConcurrency(int v) {
            taskConcurrency = v;
            return this;
        }

        /// Failure detection period (default 1 s): each node probes one member per period, so a member is
        /// probed about once per period, by one node or another.
        ///
        /// @param v delay between successive membership probes
        /// @return this builder for chaining
        public Builder probeInterval(Duration v) {
            probeInterval = Objects.requireNonNull(v);
            return this;
        }
        /// How long a ping waits for its answer before other members are asked to try (default 500 ms).
        /// Must be shorter than the probe interval, which bounds the indirect pings too.
        ///
        /// @param v wait for a direct reply, shorter than the probe interval
        /// @return this builder for chaining
        public Builder probeTimeout(Duration v) {
            probeTimeout = Objects.requireNonNull(v);
            return this;
        }
        /// Members asked to ping a member that did not answer directly (default 3; 0 disables).
        ///
        /// @param v number of peers asked to retry a probe, zero to disable
        /// @return this builder for chaining
        public Builder indirectProbes(int v) {
            indirectProbes = v;
            return this;
        }
        /// How long a suspected member has to refute before it is declared dead and its partitions move
        /// (default 5 s). Longer than the longest pause (garbage collection) a node may take. It does not
        /// apply to a killed process: its host refuses connections, and the member is declared dead once a
        /// second attempt, one probe timeout later, is refused too.
        ///
        /// @param v grace period before declaring a suspected member dead
        /// @return this builder for chaining
        public Builder suspicionTimeout(Duration v) {
            suspicionTimeout = Objects.requireNonNull(v);
            return this;
        }
        /// Period of the full member list exchange with a random member, which also looks for discovery
        /// addresses missing from the member list: how fast the two sides of a healed network cut find
        /// each other (default 5 s).
        ///
        /// @param v interval between membership exchanges with a random peer
        /// @return this builder for chaining
        public Builder syncInterval(Duration v) {
            syncInterval = Objects.requireNonNull(v);
            return this;
        }
        /// Pause between full Merkle comparison rounds (default 30 seconds; zero disables them).
        ///
        /// @param interval delay between comparison rounds, or zero to disable them
        /// @return this builder for chaining
        public Builder antiEntropyInterval(Duration interval) {
            if (interval.isNegative()) throw new IllegalArgumentException("antiEntropyInterval must not be negative");
            antiEntropyInterval = interval;
            return this;
        }

        /// How long multicast listens for other nodes before the first join attempt.
        ///
        /// @param v multicast discovery period before the first join attempt
        /// @return this builder for chaining
        public Builder joinWait(Duration v) {
            joinWait = v;
            return this;
        }
        /// Timeout of one call to another node.
        ///
        /// @param v time budget for a single call to another member, at least one millisecond
        /// @return this builder for chaining
        public Builder callTimeout(Duration v) {
            callTimeout = v;
            return this;
        }
        /// Total time a map operation may take, retries included.
        ///
        /// @param v total map operation budget including retries
        /// @return this builder for chaining
        public Builder operationTimeout(Duration v) {
            operationTimeout = v;
            return this;
        }
        /// How long a removed key is remembered. A cluster split that heals after this delay can bring a
        /// removed key back.
        ///
        /// @param v duration for which removal markers protect against stale replicas
        /// @return this builder for chaining
        public Builder tombstoneTtl(Duration v) {
            tombstoneTtl = v;
            return this;
        }
        /// How far ahead of this machine's clock another node's clock may be and still be followed
        /// (default 1 minute). Timestamps from a node further ahead are not followed and a warning is
        /// logged; its writes keep their dates, so they win conflicts with concurrent writes until real
        /// time catches up. Keep the machines synchronized (NTP) well within this.
        ///
        /// @param v maximum tolerated lead of a remote clock over the local clock
        /// @return this builder for chaining
        public Builder maxClockDrift(Duration v) {
            maxClockDrift = Objects.requireNonNull(v);
            return this;
        }
        /// Logs the ASCII banner at start (default true).
        ///
        /// @param v whether startup prints the member banner
        /// @return this builder for chaining
        public Builder banner(boolean v) {
            banner = v;
            return this;
        }

        /// Installs a tracer for single-key operations. Disabled by default.
        ///
        /// @param tracer instrumentation for single-key operations
        /// @return this builder for chaining
        public Builder mapTracer(MapTracer tracer) {
            mapTracer = Objects.requireNonNull(tracer);
            return this;
        }

        /// Supplies the transport implementation used to connect this member to its peers.
        ///
        /// @param v factory opening this node's network transport
        /// @return this builder for chaining
        public Builder transportFactory(TransportFactory v) {
            transportFactory = Objects.requireNonNull(v);
            return this;
        }
        /// Highest TCP frame version to offer: 1, or 2 (default), negotiated on each connection. It does
        /// not let a member join members of another version of Legio, which refuse it.
        ///
        /// @param version highest supported frame version, 1 or 2
        /// @return this builder for chaining
        public Builder protocolVersion(int version) {
            if (version != 1 && version != 2)
                throw new IllegalArgumentException("Supported Legio protocol versions: 1 and 2");
            protocolVersion = version;
            return this;
        }
        /// Adds a way to find other nodes, asked along with seeds and multicast.
        ///
        /// @param v additional source of initial peer addresses
        /// @return this builder for chaining
        public Builder discovery(Discovery v) {
            discoveries.add(Objects.requireNonNull(v));
            return this;
        }
        /// Replaces the built-in format entirely; [#typeSerializer], [#registerType] and
        /// [#javaSerialization] then cannot be used. Must give the same bytes for equal keys, on every
        /// node.
        ///
        /// @param v codec used for keys and values on all members
        /// @return this builder for chaining
        public Builder serializer(Serializer v) {
            serializer = Objects.requireNonNull(v);
            return this;
        }

        /// Writes values of exactly `v.type()` with `v`, under `v.typeId()`. Register the same serializer,
        /// with the same id, on every JVM that reads or writes the type.
        ///
        /// @param v codec and stable type identifier for one application type
        /// @return this builder for chaining
        /// @throws IllegalArgumentException if the id is below [TypeSerializer#FIRST_APPLICATION_ID]
        ///                                  or already taken, or the class already registered
        public Builder typeSerializer(TypeSerializer<?> v) {
            addTypeId(v.type(), v.typeId());
            typeSerializers.add(v);
            return this;
        }

        /// Gives a record or an enum a stable type id. Without it, a record or enum is still written in
        /// the compact format, with its full class name instead of the id: registering saves the name's
        /// bytes and lets the class be renamed or moved. Every JVM that reads the type needs the same
        /// registration; two different classes may use the same id on two JVMs (an older and a newer
        /// version of a record).
        ///
        /// Records evolve by component name: a component added since the value was written reads as
        /// `null`, `0` or `false`; a removed one is ignored; renaming a component
        /// loses its value; changing its type fails on read. Enums are written by constant name.
        ///
        /// @param recordOrEnum application record or enum shared by the members
        /// @param typeId stable numeric identifier shared by all members
        /// @return this builder for chaining
        /// @throws IllegalArgumentException if the class is not a record or enum, the id is below
        ///                                  [TypeSerializer#FIRST_APPLICATION_ID] or already taken,
        ///                                  or the class already registered
        public Builder registerType(Class<?> recordOrEnum, int typeId) {
            if (!recordOrEnum.isRecord() && !recordOrEnum.isEnum()) {
                throw new IllegalArgumentException(
                        recordOrEnum.getName() + " is neither a record nor an enum: write a TypeSerializer for it");
            }
            addTypeId(recordOrEnum, typeId);
            registeredTypes.put(recordOrEnum, typeId);
            return this;
        }

        /// Whether `Serializable` values that have no compact form (no built-in, registered, record or
        /// enum form) use Java serialization (default `true`). Off, writing such a value and reading one
        /// written with Java serialization both fail with an error naming the type. Turning it off also
        /// keeps Java deserialization, and the code it can run, out of this JVM.
        ///
        /// @param v whether the value serializer can fall back to Java serialization
        /// @return this builder for chaining
        public Builder javaSerialization(boolean v) {
            javaSerialization = v;
            return this;
        }

        /// Adds classes that Java deserialization accepts, on top of the default list: the exported
        /// packages of `java.base`, Legio's classes (`io.fginc.legio.**`), the classes of
        /// {@link Applications deployed applications}, and the types given to [#registerType]
        /// and [#typeSerializer]. Everything else is refused when a value, a task, an entry
        /// processor or an exception is read, with an error naming the class: a class that happens to
        /// be on the class path cannot be used to run code by sending crafted bytes.
        ///
        /// Each pattern is a class name (`com.acme.Order`), a package (`com.acme.*`,
        /// its classes only), a package and its subpackages (`com.acme.**`), or a name prefix
        /// (`com.acme.Order*`). Allow the classes of your tasks and values, never a whole library:
        /// every node of the cluster needs the same list.
        ///
        /// For a lambda declared inside `OrderJob`, configure every executing member:
        ///
        /// ```java
        /// String owner = OrderJob.class.getName();
        /// builder.javaSerializationAllow(owner, owner + "$$Lambda*");
        /// ```
        ///
        /// @param patterns additional trusted class names or patterns accepted for deserialization
        /// @return this builder for chaining
        /// @throws IllegalArgumentException for an empty pattern, or one with `*` elsewhere than
        ///                                  at its end, or with `;`, `!`, `=`,
        ///                                  `/` or a space
        public Builder javaSerializationAllow(String... patterns) {
            for (String pattern : patterns) {
                Objects.requireNonNull(pattern, "pattern");
                int star = pattern.indexOf('*');
                if (pattern.isEmpty()
                        || star >= 0
                                && !(star == pattern.length() - 1
                                        || pattern.endsWith(".**") && star == pattern.length() - 2)
                        || pattern.chars()
                                .anyMatch(c ->
                                        c == ';' || c == '!' || c == '=' || c == '/' || Character.isWhitespace(c))) {
                    throw new IllegalArgumentException("Not a class name or pattern (com.acme.Order, com.acme.*,"
                            + " com.acme.**, com.acme.Order*): '" + pattern + "'");
                }
                javaSerializationAllow.add(pattern);
            }
            return this;
        }

        private void addTypeId(Class<?> type, int typeId) {
            if (typeIds.containsValue(type)) {
                throw new IllegalArgumentException(type.getName() + " is registered twice");
            }
            if (typeId < TypeSerializer.FIRST_APPLICATION_ID) {
                throw new IllegalArgumentException("Type id " + typeId + " of " + type.getName()
                        + " is reserved: application ids start at " + TypeSerializer.FIRST_APPLICATION_ID);
            }
            Class<?> sameId = typeIds.putIfAbsent(typeId, type);
            if (sameId != null) {
                throw new IllegalArgumentException(
                        "Type id " + typeId + " given to both " + sameId.getName() + " and " + type.getName());
            }
        }

        /// Selects the clock used by this node, for example to control time in a simulation.
        ///
        /// @param v source of time for this member
        /// @return this builder for chaining
        public Builder clock(Clock v) {
            clock = Objects.requireNonNull(v);
            return this;
        }
        /// Called once per node with the partition count, to create the store of its map entries in place
        /// of the heap store. The node owns the store: one that is [AutoCloseable] is closed when the node
        /// shuts down. For entries outside the heap, the `legio-offheap` module: `partitionStore(n -> new
        /// OffHeapPartitionStore(n, maxBytes))`.
        ///
        /// @param v factory receiving the number of partitions to allocate
        /// @return this builder for chaining
        public Builder partitionStore(IntFunction<PartitionStore> v) {
            partitionStore = Objects.requireNonNull(v);
            return this;
        }

        /// Where this node keeps the blocks of file contents, when it is a
        /// data member (default [FileStorage#MEMORY]).
        ///
        /// - `MEMORY`: on the Java heap. The files of the cluster must fit in the heap of its
        ///       members (times the number of copies); a node keeps nothing across a restart.
        /// - `DISK`: one file per block under [#fileStorageDir(Path)], written to a
        ///       temporary file, synced, then renamed, with a checksum. Only references stay on the
        ///       heap, so files can exceed the memory of the cluster. A node restarted on the same
        ///       directory with the same identity finds its blocks again: they count as its copy
        ///       while it catches up with the others. Blocks of a node down for longer than
        ///       [#tombstoneTtl(Duration)] are discarded at its start: files deleted meanwhile
        ///       could come back otherwise.
        ///
        /// File metadata (names, sizes, directories) stays in memory in both cases: a restart of
        /// the whole cluster loses the files, blocks on disk or not.
        ///
        /// @param v storage backend for file blocks
        /// @return this builder for chaining
        public Builder fileStorage(FileStorage v) {
            fileStorage = Objects.requireNonNull(v, "fileStorage");
            return this;
        }

        /// Directory of the blocks with [FileStorage#DISK] (default `blocks` under the node's {@link
        /// #dataDir(Path) data directory}, or under its default identity slot). Locked while the node
        /// runs. Required when the identity is not kept on disk ([#nodeId], `persistIdentity(false)`) and
        /// no data directory is set.
        ///
        /// @param v local directory for disk-backed blocks
        /// @return this builder for chaining
        public Builder fileStorageDir(Path v) {
            fileStorageDir = Objects.requireNonNull(v, "fileStorageDir");
            return this;
        }

        /// Most bytes of blocks this node keeps, primary and backup copies. Default: half the maximum heap
        /// (`-Xmx`) with [FileStorage#MEMORY], no limit with [FileStorage#DISK]. A block write past it
        /// fails: the file being written is not published, as when the disk is full. The limit is per
        /// node: several nodes in one JVM share its heap, so give each its part.
        ///
        /// @param v block storage limit in bytes on this member
        /// @return this builder for chaining
        public Builder fileStorageMaxBytes(long v) {
            if (v <= 0) throw new IllegalArgumentException("fileStorageMaxBytes must be positive");
            fileStorageMaxBytes = v;
            return this;
        }

        /// Copies of a file, the primary's included, written before its upload is confirmed; with
        /// fewer, the upload fails and publishes nothing. By default, every copy the data members
        /// present allow: `backupCount + 1`, or fewer in a smaller cluster, down to one on a
        /// lone node.
        ///
        /// A number set here is firm: a cluster of fewer data members refuses uploads. `1`
        /// confirms an upload even when its backups failed (they are retried later): losing the
        /// primary before that loses the file. At most `backupCount + 1`. Same value on every
        /// member.
        ///
        /// @param v number of copies required before acknowledging a block write
        /// @return this builder for chaining
        public Builder fileMinCopies(int v) {
            if (v < 1) throw new IllegalArgumentException("fileMinCopies (LEGIO_FILES_MIN_COPIES) must be >= 1");
            fileMinCopies = v;
            return this;
        }

        /// With `true` (default), the node forces the block file before acknowledging a write.
        /// On POSIX it also forces the directory entries and uses a temporary hard link when
        /// replacing a block. Durability across power loss depends on the file system and device
        /// honoring these requests. On Windows the JDK cannot force directory entries.
        /// With `false`, the operating system schedules writes and a power loss can lose recent blocks.
        ///
        /// @param v whether to synchronize disk writes before acknowledgement
        /// @return this builder for chaining
        public Builder fileStorageSync(boolean v) {
            fileStorageSync = v;
            return this;
        }

        /// Bytes of blocks read back per second, in the background, to find damaged or lost blocks before
        /// a reader does (default 8 MiB/s: a node holding 1 TiB checks it all in about 36 hours); `0`
        /// turns it off. A damaged block is dropped and copied back from another member. Runs with
        /// [FileStorage#DISK] and with an application's [#blockStore], not in memory.
        ///
        /// @param bytesPerSecond per-member budget for checking stored blocks
        /// @return this builder for chaining
        public Builder fileStorageScrubRate(long bytesPerSecond) {
            if (bytesPerSecond < 0) throw new IllegalArgumentException("fileStorageScrubRate must be >= 0");
            fileStorageScrubRate = bytesPerSecond;
            return this;
        }

        /// Called once per node to create its [BlockStore], in place of the one
        /// [#fileStorage(FileStorage)] names. A store that keeps blocks across restarts gets them back
        /// into the node at start.
        ///
        /// @param v factory providing a block store for this node
        /// @return this builder for chaining
        public Builder blockStore(Supplier<BlockStore> v) {
            blockStore = Objects.requireNonNull(v, "blockStore");
            return this;
        }

        /// Keeps the maps named here on disk, as [MapConfig.Builder#persistent] does (default: none); a
        /// name ending with `*` is a pattern, which never matches Legio's own maps. Adds to the names
        /// given before. Handy where maps are not configured in code (`LEGIO_PERSISTENT_MAPS` for
        /// `legio-server`).
        ///
        /// @param names map names or wildcard patterns to include
        /// @return this builder for chaining
        public Builder persistentMaps(String... names) {
            for (String name : names) {
                persistentMaps.add(pattern(name, "persistent map"));
            }
            return this;
        }

        /// Keeps the maps named here outside the Java heap, as [MapConfig.Builder#storage] with
        /// [MapConfig.Storage#OFF_HEAP] does (default: none); a name ending with `*` is a pattern, which
        /// never matches Legio's own maps. Adds to the names given before (`LEGIO_OFFHEAP_MAPS` for
        /// `legio-server`). Needs the `legio-offheap` module: without it the node refuses to start.
        ///
        /// @param names map names or wildcard patterns to include
        /// @return this builder for chaining
        public Builder offHeapMaps(String... names) {
            for (String name : names) {
                offHeapMaps.add(pattern(name, "off-heap map"));
            }
            return this;
        }

        /// Most bytes of native memory the off-heap maps take on this member, primary and backup copies
        /// together (default: no limit). A write that would go beyond evicts entries of its map when the
        /// map has a {@link MapConfig.Builder#maxSize maximum size}, else it is refused with a
        /// [io.fginc.legio.api.LegioException]; removals always go through. The heap does not include this
        /// memory: leave room for it beside `-Xmx` (and the container's limit).
        ///
        /// @param bytes per-member limit for native map storage
        /// @return this builder for chaining
        public Builder offHeapMaxBytes(long bytes) {
            if (bytes <= 0) throw new IllegalArgumentException("offHeapMaxBytes must be positive: " + bytes);
            offHeapMaxBytes = bytes;
            return this;
        }

        /// Creates the store of the off-heap maps, in place of the one [java.util.ServiceLoader] finds
        /// (`legio-offheap`).
        ///
        /// @param v provider used to allocate native storage for off-heap maps
        /// @return this builder for chaining
        public Builder offHeapStores(OffHeapStoreProvider v) {
            offHeapStores = Objects.requireNonNull(v, "offHeapStores");
            return this;
        }

        /// Largest message a member sends or accepts from another, in bytes (default 64 MiB, from 16 MiB
        /// to 1 GiB). A peer that announces a larger one is disconnected before anything is allocated
        /// for it. Set the same value on every member.
        ///
        /// What grows with the data travels in pieces of at most a few MiB: partition copies,
        /// listings, batches, events, repairs, shuffles, backups. What travels whole, and must fit,
        /// is one item: a map entry (key and value), a task with what it captures and its result, a
        /// CP command and its result, and the result of a dataset job (`collect`). A write of
        /// an entry that cannot fit is refused at once; a task or result that cannot fit fails with
        /// a `LegioException` that says so. Raise the limit to carry larger items; each member
        /// may then hold several such messages in its heap at once.
        ///
        /// @param bytes largest transport message the member may accept
        /// @return this builder for chaining
        public Builder maxMessageBytes(long bytes) {
            if (bytes < TransportFactory.Settings.MIN_MESSAGE_BYTES
                    || bytes > TransportFactory.Settings.MAX_MESSAGE_BYTES) {
                throw new IllegalArgumentException("maxMessageBytes must be between "
                        + TransportFactory.Settings.MIN_MESSAGE_BYTES + " and "
                        + TransportFactory.Settings.MAX_MESSAGE_BYTES
                        + " bytes, not " + bytes);
            }
            maxMessageBytes = (int) bytes;
            return this;
        }

        /// Directory of the persistent maps' journals and snapshots (default `maps` under the node's
        /// {@link #dataDir(Path) data directory}, or under its default identity slot). Locked while the
        /// node runs. Required when the identity is not kept on disk and no data directory is set. Give it
        /// a disk of its own for the best write latency.
        ///
        /// @param v local directory for this member's journals and snapshots
        /// @return this builder for chaining
        public Builder persistenceDir(Path v) {
            persistenceDir = Objects.requireNonNull(v, "persistenceDir");
            return this;
        }

        /// Directory under which `LegioNode.backupMaps(String)` writes a backup of the persistent maps, one
        /// sub-directory per name, and `LegioNode.restoreMaps(String)` reads it; what the HTTP API and `legio
        /// backup` use. No default: backups by name are refused without it. A backup lands on the member
        /// that takes it: give it a volume that outlives the member, or copy the directory elsewhere.
        ///
        /// @param v base directory for named backups and restores
        /// @return this builder for chaining
        public Builder backupDir(Path v) {
            backupDir = Objects.requireNonNull(v, "backupDir");
            return this;
        }

        /// When a change of a persistent map is on the disk of the member that holds the copy
        /// (default [PersistenceSync#INTERVAL]). In every mode, a member whose process dies
        /// (`kill -9`, out of memory) loses nothing it acknowledged: the operating system
        /// still writes it. The mode matters when the machine itself stops (power loss, kernel panic):
        ///
        /// - `ALWAYS`: a write is acknowledged once synced (`fsync`) on every copy
        ///       that took it. Nothing acknowledged is lost, even if every machine loses power at
        ///       once. Each write waits for a sync of its partition's journal, shared by the
        ///       writes of the partition that wait at the same time; a migrated copy or an
        ///       expiry sweep is synced once.
        /// - `INTERVAL`: synced every [#persistenceSyncInterval] (default 100 ms).
        ///       Machines losing power together lose at most the writes of their last interval; a
        ///       single machine loses nothing its other copies hold.
        /// - `NONE`: the operating system writes back when it decides (about 30 s on
        ///       Linux). For data that the other copies, or a reload, can give back.
        ///
        /// @param v policy controlling when journal writes reach disk
        /// @return this builder for chaining
        public Builder persistenceSync(PersistenceSync v) {
            persistenceSync = Objects.requireNonNull(v, "persistenceSync");
            return this;
        }

        /// Sync period with [PersistenceSync#INTERVAL] (default 100 ms).
        ///
        /// @param v duration between flushes in interval mode
        /// @return this builder for chaining
        public Builder persistenceSyncInterval(Duration v) {
            Objects.requireNonNull(v, "persistenceSyncInterval");
            if (!v.isPositive()) throw new IllegalArgumentException("persistenceSyncInterval must be positive");
            persistenceSyncInterval = v;
            return this;
        }

        /// How long a member that restarts with persistent maps waits for the data members it ran with
        /// (default 5 minutes), when the whole cluster restarts. Until they are all back, the persistent
        /// maps are not served, so that no read misses a copy still to come; a member that waits holds no
        /// partition, so while none of them is back, no map is. After it, the persistent maps are served
        /// without the absent members, except the partitions whose copies were all on them: those stay
        /// unavailable until the members come back or an operator accepts the loss
        /// (`LegioNode.acceptDataLoss`).
        ///
        /// @param v maximum wait for missing members during recovery
        /// @return this builder for chaining
        public Builder persistenceRecoveryTimeout(Duration v) {
            Objects.requireNonNull(v, "persistenceRecoveryTimeout");
            if (v.isNegative()) throw new IllegalArgumentException("persistenceRecoveryTimeout must not be negative");
            persistenceRecoveryTimeout = v;
            return this;
        }

        /// Bytes of journal after which a partition's entries are written to a new snapshot and its
        /// journals deleted (default 8 MiB). A partition larger than that waits until its journals hold as
        /// many bytes as its last snapshot, so that the disk holds at most about twice the data, and
        /// writing snapshots costs at most one extra write of each byte.
        ///
        /// @param v journal size threshold in bytes for snapshotting
        /// @return this builder for chaining
        public Builder persistenceLogBytes(long v) {
            if (v <= 0) throw new IllegalArgumentException("persistenceLogBytes must be positive");
            persistenceLogBytes = v;
            return this;
        }

        /// Settings of the map `name`. A name ending with `*` is a pattern: `"cache-*"` applies to every
        /// map whose name starts with `cache-`, `"*"` to every map. An exact name wins over patterns, a
        /// longer pattern over a shorter one. Give every node the same map settings.
        ///
        /// @param name map name or name pattern to configure
        /// @param config settings to apply to matching names
        /// @return this builder for chaining
        public Builder map(String name, MapConfig config) {
            maps.put(pattern(name, "map"), Objects.requireNonNull(config, "config"));
            return this;
        }

        /// Settings of the file tree `name`, or of every tree matching a pattern
        /// ending with `*`, as for [#map]. Give the same settings to every JVM that uses the tree.
        ///
        /// @param name map name or name pattern to configure
        /// @param config settings to apply to matching names
        /// @return this builder for chaining
        public Builder storagePolicy(String name, StoragePolicy config) {
            storagePolicies.put(pattern(name, "file tree"), Objects.requireNonNull(config, "config"));
            return this;
        }

        /// The keys of the {@linkplain MapConfig.Builder#encrypted encrypted} maps and file trees this JVM
        /// uses (default: none, or [KeyProvider#fromEnvironment(Map)] when `LEGIO_KEY_CURRENT` is set and
        /// [#environment] is applied). Required as soon as one map or tree is encrypted; the node checks
        /// the keys when it starts.
        ///
        /// @param v provider of key material for encrypted data
        /// @return this builder for chaining
        public Builder keyProvider(KeyProvider v) {
            keyProvider = Objects.requireNonNull(v, "keyProvider");
            return this;
        }

        /// Mutual TLS 1.3 between nodes (default: off, plaintext). Every node of the cluster needs it: a
        /// node with TLS refuses a plaintext peer and the reverse. With [#environment], set when
        /// `LEGIO_TLS_KEYSTORE` or `LEGIO_TLS_CERTIFICATE` is.
        ///
        /// @param v mutual TLS settings for peer connections
        /// @return this builder for chaining
        /// @throws IllegalArgumentException for PEM files without the authorities
        public Builder tls(TlsConfig v) {
            tls = Objects.requireNonNull(v, "tls").between();
            return this;
        }

        /// A secret every node of the cluster holds (default: none). When a connection opens, both
        /// nodes prove they hold it without sending it (HMAC-SHA256 challenge-response); a node with
        /// another secret, or none, is refused and cannot join. Multicast announcements are signed
        /// with it, so nodes ignore the announcements of other clusters.
        ///
        /// Without {@link #tls TLS} the secret authenticates the nodes but **encrypts nothing**:
        /// anyone on the network can read the traffic, and alter it once a connection is open. A peer
        /// that does not hold the secret also sees one proof per connection it makes, from which a
        /// short secret could be guessed offline: use a long random value ({@code openssl rand
        /// -base64 32}).
        ///
        /// @param v shared secret of at least 16 characters, kept out of logs
        /// @return this builder for chaining
        /// @throws IllegalArgumentException when shorter than 16 characters
        public Builder clusterSecret(String v) {
            Objects.requireNonNull(v, "clusterSecret");
            if (v.length() < 16) {
                throw new IllegalArgumentException(
                        "The cluster secret must have at least 16 characters; use a random one (openssl rand -base64 32)");
            }
            clusterSecret = new SecretKeySpec(v.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
            return this;
        }

        private static String pattern(String name, String what) {
            Objects.requireNonNull(name, "name");
            if (name.isEmpty() || name.indexOf('*') >= 0 && name.indexOf('*') != name.length() - 1) {
                throw new IllegalArgumentException(
                        what + " name or pattern must be non-empty, '*' only at its end: " + name);
            }
            return name;
        }

        private static void positive(Duration value, String name) {
            Objects.requireNonNull(value, name);
            if (!value.isPositive()) throw new IllegalArgumentException(name + " must be positive: " + value);
        }

        /** A multicast address: 224.0.0.0/4 in IPv4, ff00::/8 in IPv6. */
        private static void requireMulticastGroup(String group) {
            Objects.requireNonNull(group, "multicast group");
            boolean multicast;
            try {
                multicast = java.net.InetAddress.getByName(group).isMulticastAddress();
            } catch (java.net.UnknownHostException e) {
                multicast = false;
            }
            if (!multicast) {
                throw new IllegalArgumentException(
                        "multicast group (LEGIO_MULTICAST_GROUP) must be a multicast address,"
                                + " 224.0.0.0 to 239.255.255.255 (239.x.x.x for a private group): " + group);
            }
        }

        /// Selects the managed node credentials issued by the Legio trust authority.
        /// The `legio-trust` provider reads the node ID, advertised host, mTLS stores and cluster secret.
        /// The built-in TCP transport requires a current authorization from the authority.
        ///
        /// @param directory private profile created by legio cluster init or join
        /// @return this builder
        public Builder trustedNode(Path directory) {
            trustDirectory = Objects.requireNonNull(directory).toAbsolutePath();
            return this;
        }

        private void loadTrustProfile() {
            if (insecure || transportFactory != null)
                throw new IllegalArgumentException("A trusted node requires the built-in secure TCP transport");
            PeerDirectoryProvider.Profile profile;
            try {
                profile = PeerDirectoryProvider.load().profile(trustDirectory);
            } catch (IOException | IllegalStateException ex) {
                throw new IllegalArgumentException("Cannot load LEGIO_TRUST_DIR profile: " + ex.getMessage(), ex);
            }
            char[] password = profile.password();
            try {
                tls(TlsConfig.builder()
                        .keyStore(profile.keyStore(), password)
                        .trustStore(profile.trustStore(), password)
                        .peerVerification(TlsConfig.PeerVerification.HOSTNAME)
                        .reloadInterval(Duration.ZERO) // the authority approved this very certificate
                        .build());
            } finally {
                Arrays.fill(password, (char) 0);
            }
            clusterSecret(profile.clusterSecret());
            nodeId(profile.id());
            publicAddress(profile.host());
        }

        /**
         * Validates the settings and creates a configuration without starting a member.
         *
         * @return a configuration ready for {@link LegioNode#start(LegioConfig)}
         * @throws IllegalArgumentException if the settings are invalid or incompatible
         */
        public LegioConfig build() {
            if (trustDirectory != null) loadTrustProfile();
            if (port < 1 || port > 65535) throw new IllegalArgumentException("port out of range: " + port);
            if (backupCount < 0) throw new IllegalArgumentException("backupCount must be >= 0");
            if (fileMinCopies > backupCount + 1)
                throw new IllegalArgumentException("fileMinCopies (LEGIO_FILES_MIN_COPIES) " + fileMinCopies
                        + " exceeds the copies kept, backupCount + 1 = " + (backupCount + 1));
            if (taskConcurrency < 1) throw new IllegalArgumentException("taskConcurrency must be >= 1");
            if (partitionCount < 1) throw new IllegalArgumentException("partitionCount must be >= 1");
            if (clusterName.isBlank()) throw new IllegalArgumentException("clusterName is blank");
            if (!maxClockDrift.isPositive()) throw new IllegalArgumentException("maxClockDrift must be positive");
            if (!probeTimeout.isPositive() || probeTimeout.compareTo(probeInterval) >= 0) {
                throw new IllegalArgumentException("probeTimeout must be positive and shorter than probeInterval");
            }
            if (indirectProbes < 0) throw new IllegalArgumentException("indirectProbes must be >= 0");
            if (!suspicionTimeout.isPositive()) throw new IllegalArgumentException("suspicionTimeout must be positive");
            if (!syncInterval.isPositive()) throw new IllegalArgumentException("syncInterval must be positive");
            positive(callTimeout, "callTimeout");
            if (callTimeout.compareTo(Duration.ofMillis(1)) < 0)
                throw new IllegalArgumentException("callTimeout must be at least 1 ms: " + callTimeout);
            positive(operationTimeout, "operationTimeout");
            positive(tombstoneTtl, "tombstoneTtl");
            positive(probeInterval, "probeInterval (LEGIO_PROBE_INTERVAL_MS)");
            Objects.requireNonNull(joinWait, "joinWait");
            if (joinWait.isNegative()) throw new IllegalArgumentException("joinWait must not be negative: " + joinWait);
            if (multicastPort < 1 || multicastPort > 65535) {
                throw new IllegalArgumentException(
                        "multicast port (LEGIO_MULTICAST_PORT) must be between 1 and 65535: " + multicastPort);
            }
            requireMulticastGroup(multicastGroup);
            if (serializer != null && (!typeIds.isEmpty() || javaSerialization != null)) {
                throw new IllegalArgumentException(
                        "typeSerializer, registerType and javaSerialization configure the built-in serializer: not with serializer(...)");
            }
            if (keyProvider == null) {
                maps.forEach((name, config) -> {
                    if (config.encrypted()) {
                        throw new IllegalArgumentException("Map '" + name + "' is encrypted: set a keyProvider");
                    }
                });
                storagePolicies.forEach((name, config) -> {
                    if (config.encrypted()) {
                        throw new IllegalArgumentException("File tree '" + name + "' is encrypted: set a keyProvider");
                    }
                });
            }
            return new LegioConfig(this);
        }

        // --- CP subsystem ---

        /// Number of CP members: the data members that keep the Raft groups of the CP subsystem
        /// (`LegioNode.cp()`). Default 0: no CP subsystem. Otherwise at least 3, and preferably odd:
        /// the groups answer while a majority of the CP members do, so 3 survive the loss of one and
        /// 5 of two, while 4 survive the loss of one only, as 3 do, for more traffic. Every member of
        /// the cluster must use the same value.
        ///
        /// The CP members are the first `count` data members to join the cluster (by process
        /// start, then uuid); the other members, lite members included, use the structures through
        /// them. When a CP member leaves for good, the next member in that order replaces it, one
        /// change at a time. Raft keeps its log on disk when the member keeps persistent maps (under
        /// their directory); otherwise in memory, and a CP member that restarts comes back as a new
        /// member.
        ///
        /// @param count number of data members participating in consensus
        /// @return this builder for chaining
        public Builder cpMemberCount(int count) {
            if (count != 0 && count < 3) {
                throw new IllegalArgumentException("cpMemberCount must be 0 (no CP subsystem) or at least 3: " + count);
            }
            cpMemberCount = count;
            cpVoters = List.of();
            return this;
        }

        /// Fixes the voters of all CP groups, including the private engine registry.
        /// Configure the same IDs on every member. Lite members may vote. All voters must
        /// meet for initial formation. No automatic substitution after a failure.
        /// Replaces any previous [#cpMemberCount(int)] selection.
        ///
        /// @param ids distinct member IDs configured with [#nodeId(String)]
        /// @return this builder for chaining
        public Builder cpVoters(String... ids) {
            var voters = List.of(ids);
            voters.forEach(Member::checkId);
            if (voters.size() < 3 || voters.stream().distinct().count() != voters.size())
                throw new IllegalArgumentException("Expected at least three distinct CP voters");
            cpVoters = voters;
            cpMemberCount = voters.size();
            return this;
        }

        /// Applied entries of a CP group's Raft log that trigger a snapshot of its state, after which the
        /// log is cut (default 10,000). A member that lags behind the cut receives the snapshot. Lower
        /// keeps less log in memory and on disk; higher snapshots less often, which matters for large
        /// states.
        ///
        /// @param entries log entries between Raft snapshots
        /// @return this builder for chaining
        public Builder cpSnapshotEntries(int entries) {
            if (entries < 1) throw new IllegalArgumentException("cpSnapshotEntries must be positive");
            cpSnapshotEntries = entries;
            return this;
        }

        // --- CP sessions ---

        /// How long the CP session of a member outlives its last command or heartbeat (default 30
        /// seconds). A member that uses CP locks or semaphores holds them through its session, which it
        /// renews in the background every third of the TTL; when the member dies or stays cut from a
        /// majority of the CP members for the TTL, the session expires and its locks and permits are
        /// freed. A short TTL frees a dead holder's lock sooner but expires a live holder that pauses
        /// longer (a GC, a slow network) and costs more heartbeats in the Raft log.
        ///
        /// @param v lifetime of an unrenewed consensus session
        /// @return this builder for chaining
        public Builder cpSessionTtl(Duration v) {
            if (!v.isPositive()) throw new IllegalArgumentException("cpSessionTtl must be positive");
            cpSessionTtl = v;
            return this;
        }
    }

    // --- CP subsystem ---

    /// {@return number of CP members; 0 when the cluster runs no CP subsystem} See {@link
    /// Builder#cpMemberCount(int)}.
    public int cpMemberCount() {
        return cpMemberCount;
    }

    /// @return the fixed CP voters, empty for automatic selection or disabled CP
    public List<String> cpVoters() {
        return cpVoters;
    }

    /// {@return applied entries that trigger a snapshot of a CP group; see {@link
    /// Builder#cpSnapshotEntries(int)}}
    public int cpSnapshotEntries() {
        return cpSnapshotEntries;
    }

    // --- CP sessions ---

    /// {@return how long a CP session outlives its last heartbeat; see {@link
    /// Builder#cpSessionTtl(Duration)}}
    public Duration cpSessionTtl() {
        return cpSessionTtl;
    }
}
