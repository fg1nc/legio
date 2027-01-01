package io.fginc.legio.reports;

import java.util.List;
import java.util.Locale;

/**
 * One setting of a launcher: its {@code LEGIO_*} variable and the option of the same name
 * ({@code LEGIO_PUBLIC_ADDRESS} is {@code --public-address}). {@link #MEMBER} lists the settings of a
 * cluster member, the same for {@code legio-server} and {@code legio-console}: {@link LauncherOptions}
 * parses and documents them from this table.
 *
 * @param option the option, with its dashes
 * @param variable the variable it takes precedence over, or null when there is none
 * @param kind what the option accepts
 * @param value the value's name in the help; for a choice, the values separated by {@code |}
 * @param group the help section
 * @param common whether {@code --help} shows it, or only {@code --help-all}
 * @param description one sentence for the help, with the default
 */
public record Setting(
        String option, String variable, Kind kind, String value, String group, boolean common, String description) {

    /** What follows an option. */
    public enum Kind {
        /** Any value. */
        TEXT,
        /** One of the listed values. */
        CHOICE,
        /** Nothing for true, or {@code =true}, {@code =false}. */
        BOOLEAN,
        /** The path of the file that holds the secret, never the secret. */
        SECRET,
        /** Like {@link #SECRET} for several keys: {@code <id>=<path>}, repeated. */
        KEYS,
        /** Nothing. */
        FLAG
    }

    private static final String NETWORK = "Cluster and network";
    private static final String SECURITY = "Security";
    private static final String IDENTITY = "Identity and placement";
    private static final String PARTITIONS = "Partitions and tasks";
    private static final String STORAGE = "Storage";
    private static final String FAILURES = "Failure detection";
    private static final String CP = "CP subsystem (Raft)";
    private static final String DATASETS = "Datasets and streams";
    /** The section of the settings about what the process prints. */
    public static final String OUTPUT = "Output";

    /** The settings that {@code LegioConfig.Builder.environment} reads. */
    public static final List<Setting> MEMBER = List.of(
            text("CLUSTER_NAME", "<name>", NETWORK, "Only members with the same name form a cluster (default: legio)")
                    .shown(),
            text("SEEDS", "<host[:port],...>", NETWORK, "Members to contact at start; turns multicast off")
                    .shown(),
            text("PUBLIC_ADDRESS", "<host>", NETWORK, "Address announced to the other members, without port")
                    .shown(),
            text(
                            "BIND_ADDRESS",
                            "<address>",
                            NETWORK,
                            "Address to listen on (default: 127.0.0.1 without secret nor TLS, else 0.0.0.0)")
                    .shown(),
            text("PORT", "<port>", NETWORK, "First cluster port tried (default: 5701, then the next free one)")
                    .shown(),
            bool("MULTICAST", NETWORK, "Find members on the local network (default: true without seeds)")
                    .shown(),
            text("MULTICAST_GROUP", "<address>", NETWORK, "Multicast group (default: 239.255.76.73)"),
            text("MULTICAST_PORT", "<port>", NETWORK, "Multicast UDP port (default: 54327)"),
            text("MAX_MESSAGE_BYTES", "<size>", NETWORK, "Largest message between members, 16m to 1g (default: 64m)"),
            choice("PROTOCOL_VERSION", "1|2", NETWORK, "Highest TCP protocol version (default: 2)"),
            text("TRUST_DIR", "<directory>", SECURITY, "Managed node profile issued by legio cluster join")
                    .shown(),
            secret("CLUSTER_SECRET", SECURITY, "secret every member must hold to join, 16 characters or more")
                    .shown(),
            bool(
                            "INSECURE",
                            SECURITY,
                            "Accept other machines without secret nor TLS: any host that reaches the port can run code"
                                    + " here (default: false)")
                    .shown(),
            text("TLS_KEYSTORE", "<path>", SECURITY, "PKCS12 store of this member's certificate: turns mutual TLS on")
                    .shown(),
            secret("TLS_KEYSTORE_PASSWORD", SECURITY, "password of the key store")
                    .shown(),
            text(
                            "TLS_TRUSTSTORE",
                            "<path>",
                            SECURITY,
                            "PKCS12 store of the cluster's authority (default: the key store)")
                    .shown(),
            secret("TLS_TRUSTSTORE_PASSWORD", SECURITY, "password of the trust store")
                    .shown(),
            text(
                    "TLS_CERTIFICATE",
                    "<path>",
                    SECURITY,
                    "PEM certificate chain of this member, instead of the PKCS12 stores: turns mutual TLS on"),
            text("TLS_PRIVATE_KEY", "<path>", SECURITY, "PEM private key of that certificate, not encrypted"),
            text("TLS_CA", "<path>", SECURITY, "PEM certificates of the cluster's authorities"),
            choice(
                    "TLS_PEER_VERIFICATION",
                    "ca|hostname",
                    SECURITY,
                    "Accept any certificate of the authority, or also check the announced address (default: ca)"),
            text(
                    "TLS_RELOAD_INTERVAL_MS",
                    "<ms>",
                    SECURITY,
                    "How often the TLS stores are read again (default: 60000, 0: only on request)"),
            text("KEY_CURRENT", "<id>", SECURITY, "Key that encrypts new writes of the encrypted maps"),
            new Setting(
                    "--key-file",
                    "LEGIO_KEY_",
                    Kind.KEYS,
                    "<id>=<path>",
                    SECURITY,
                    false,
                    "File of the AES-256 key <id>, 32 bytes in base64; repeat it for each key (variable LEGIO_KEY_<id>)"),
            secret("HMAC_KEY", SECURITY, "HMAC key of the encrypted map keys, 32 bytes or more in base64"),
            bool("JAVA_SERIALIZATION", SECURITY, "Accept Java serialization for values (default: true)"),
            text("JAVA_SERIALIZATION_ALLOW", "<class,...>", SECURITY, "Extra classes that deserialization accepts"),
            bool("LITE_MEMBER", IDENTITY, "Join without holding data (default: false)")
                    .shown(),
            text("DATA_DIR", "<path>", IDENTITY, "Identity and data directory (default: ~/.legio/<cluster>/node-<n>)")
                    .shown(),
            text("NODE_ID", "<id>", IDENTITY, "Fixed member id, such as a pod name; never shared by two members"),
            bool("PERSIST_IDENTITY", IDENTITY, "Keep the same id across restarts (default: true)"),
            text("ZONE", "<name>", IDENTITY, "Zone of this member: copies go to distinct zones"),
            text("RACK", "<name>", IDENTITY, "Rack of this member"),
            text("HOST", "<name>", IDENTITY, "Machine of this member: copies go to distinct machines"),
            text("BACKUP_COUNT", "<n>", PARTITIONS, "Backup copies of each entry (default: 1)")
                    .shown(),
            text("PARTITION_COUNT", "<n>", PARTITIONS, "Partitions, the same on every member (default: 271)"),
            text("BASELINE_DELAY_MS", "<ms>", PARTITIONS, "Time a departed member's place is kept (default: 0)"),
            text("TASK_CONCURRENCY", "<n>", PARTITIONS, "Tasks run at once here (default: number of processors)"),
            text(
                    "JOB_RETENTION_MS",
                    "<ms>",
                    PARTITIONS,
                    "Time a finished job stays registered, 0 until it is removed (default: 0)"),
            text("PERSISTENT_MAPS", "<name,...>", STORAGE, "Maps kept on disk across restarts, * allowed in names")
                    .shown(),
            text("PERSISTENCE_DIR", "<path>", STORAGE, "Their journals and snapshots (default: <data dir>/maps)"),
            choice(
                    "PERSISTENCE_SYNC",
                    "always|interval|none",
                    STORAGE,
                    "Sync a write to disk before the answer, at intervals, or never (default: interval)"),
            text("PERSISTENCE_SYNC_INTERVAL_MS", "<ms>", STORAGE, "Period with interval (default: 100)"),
            text(
                    "PERSISTENCE_RECOVERY_TIMEOUT_MS",
                    "<ms>",
                    STORAGE,
                    "Wait for the members when the whole cluster restarts (default: 300000)"),
            text("PERSISTENCE_LOG_BYTES", "<size>", STORAGE, "Journal size that triggers a snapshot (default: 8m)"),
            text("BACKUP_DIR", "<path>", STORAGE, "Directory of the backups taken by name; refused without it"),
            text("OFFHEAP_MAPS", "<name,...>", STORAGE, "Maps kept outside the Java heap, * allowed in names"),
            text("OFFHEAP_MAX_BYTES", "<size>", STORAGE, "Most native memory they take here (default: no limit)"),
            choice("FILES_STORE", "memory|disk", STORAGE, "Where file blocks are kept (default: memory)"),
            text("FILES_DIR", "<path>", STORAGE, "Blocks on disk (default: <data dir>/blocks)"),
            text(
                    "FILES_MAX_BYTES",
                    "<size>",
                    STORAGE,
                    "Most bytes of blocks here (default: half the heap in memory, no limit on disk)"),
            text("FILES_MIN_COPIES", "<n>", STORAGE, "Copies written before an upload is confirmed (default: all)"),
            bool("FILES_SYNC", STORAGE, "Sync each block to disk before answering (default: true)"),
            text(
                    "FILES_SCRUB_RATE",
                    "<size>",
                    STORAGE,
                    "Bytes read back per second to find damage, 0 for none (default: 8m)"),
            text("PROBE_INTERVAL_MS", "<ms>", FAILURES, "Time between two probes (default: 1000)"),
            text("PROBE_TIMEOUT_MS", "<ms>", FAILURES, "Wait for an answer before asking others (default: 500)"),
            text("INDIRECT_PROBES", "<n>", FAILURES, "Members asked to probe a silent one (default: 3)"),
            text("SUSPICION_TIMEOUT_MS", "<ms>", FAILURES, "Time a suspect has to answer (default: 5000)"),
            text("SYNC_INTERVAL_MS", "<ms>", FAILURES, "Time between two exchanges of member lists (default: 5000)"),
            text(
                    "ANTI_ENTROPY_INTERVAL_MS",
                    "<ms>",
                    FAILURES,
                    "Pause between two partition repairs, 0 for none (default: 30000)"),
            text("CP_MEMBERS", "<n>", CP, "Members of the CP subsystem, 0 or at least 3 (default: 0)"),
            text("CP_VOTERS", "<id,...>", CP, "Node ids of the fixed voters, at least 3, instead of --cp-members"),
            text("CP_SNAPSHOT_ENTRIES", "<n>", CP, "Raft entries that trigger a snapshot (default: 10000)"),
            text("CP_SESSION_TTL_MS", "<ms>", CP, "Life of a session without heartbeat (default: 30000)"),
            text("SHUFFLE_MEMORY", "<size>", DATASETS, "Shuffle output kept in memory before the disk (default: 64m)"),
            text("SHUFFLE_DIR", "<path>", DATASETS, "Where it goes next (default: the temporary directory)"),
            bool("DATASET_ADAPTIVE", DATASETS, "Reshape stages by their shuffle sizes (default: true)"),
            text(
                    "DATASET_TARGET_PARTITION_BYTES",
                    "<size>",
                    DATASETS,
                    "Bytes of small partitions grouped in one task (default: 64m)"),
            text(
                    "DATASET_SKEW_FACTOR",
                    "<x>",
                    DATASETS,
                    "Times the median size that make a partition skewed (default: 5)"),
            text("DATASET_SKEW_MIN_BYTES", "<size>", DATASETS, "Smaller partitions are never split (default: 64m)"),
            bool("DATASET_SPECULATION", DATASETS, "Run a second copy of late tasks (default: true)"),
            text(
                    "DATASET_MAX_SPECULATIVE_COPIES",
                    "<count>",
                    DATASETS,
                    "Maximum concurrent speculative copies per round (default: task concurrency, zero disables copies)"),
            text(
                    "DATASET_SPECULATION_MULTIPLIER",
                    "<x>",
                    DATASETS,
                    "Times the median duration that make a task late (default: 1.5)"),
            text(
                    "DATASET_SPECULATION_QUANTILE",
                    "<0..1>",
                    DATASETS,
                    "Share of a stage done before any second copy (default: 0.75)"),
            text(
                    "DATASET_SPECULATION_MIN_DELAY_MS",
                    "<ms>",
                    DATASETS,
                    "Younger tasks never get a second copy (default: 1000)"),
            text(
                    "STREAM_CHECKPOINT_INTERVAL_MS",
                    "<ms>",
                    DATASETS,
                    "Time between two checkpoints, 0 for none (default: 0)"),
            text("STREAM_CHECKPOINT_TIMEOUT_MS", "<ms>", DATASETS, "Longest checkpoint (default: 60000)"),
            bool("BANNER", OUTPUT, "Show the banner at start (default: true)"));

    /** A setting with a value; {@code name} is the variable without {@code LEGIO_}. */
    public static Setting text(String name, String value, String group, String description) {
        return new Setting(option(name), "LEGIO_" + name, Kind.TEXT, value, group, false, description);
    }

    /** A setting among {@code choices}, separated by {@code |}. */
    public static Setting choice(String name, String choices, String group, String description) {
        return new Setting(option(name), "LEGIO_" + name, Kind.CHOICE, choices, group, false, description);
    }

    /** A setting that is true or false. */
    public static Setting bool(String name, String group, String description) {
        return new Setting(option(name), "LEGIO_" + name, Kind.BOOLEAN, "true|false", group, false, description);
    }

    /** A secret: the option names the file that holds it. {@code description} follows "File with the". */
    public static Setting secret(String name, String group, String description) {
        return new Setting(
                option(name) + "-file",
                "LEGIO_" + name,
                Kind.SECRET,
                "<path>",
                group,
                false,
                "File with the " + description);
    }

    /** An option of the launcher itself, without variable; without value when {@code value} is null. */
    public static Setting own(String option, String value, String group, String description) {
        return new Setting(option, null, value == null ? Kind.FLAG : Kind.TEXT, value, group, true, description);
    }

    /** The same setting, shown by {@code --help}. */
    public Setting shown() {
        return new Setting(option, variable, kind, value, group, true, description);
    }

    private static String option(String name) {
        return "--" + name.toLowerCase(Locale.ROOT).replace('_', '-');
    }
}
