package io.fginc.legio.examples;

import io.fginc.legio.examples.cache.JCacheDemo;
import io.fginc.legio.examples.client.ProtocolDemo;
import io.fginc.legio.examples.cluster.BackupDemo;
import io.fginc.legio.examples.cluster.BaselineDemo;
import io.fginc.legio.examples.cluster.ConflictResolverDemo;
import io.fginc.legio.examples.cluster.ConsistencyDemo;
import io.fginc.legio.examples.cluster.DoctorDemo;
import io.fginc.legio.examples.cluster.LiteMemberDemo;
import io.fginc.legio.examples.cluster.MerkleDemo;
import io.fginc.legio.examples.cluster.PersistenceDemo;
import io.fginc.legio.examples.cluster.RedundancyDemo;
import io.fginc.legio.examples.cluster.RestartDemo;
import io.fginc.legio.examples.cluster.RollingDemo;
import io.fginc.legio.examples.cluster.SplitBrainDemo;
import io.fginc.legio.examples.cluster.SplitHealDemo;
import io.fginc.legio.examples.cluster.StatesDemo;
import io.fginc.legio.examples.cluster.TopologyDemo;
import io.fginc.legio.examples.cluster.WireDemo;
import io.fginc.legio.examples.compute.Arrow;
import io.fginc.legio.examples.compute.BatchMonteCarlo;
import io.fginc.legio.examples.compute.Client;
import io.fginc.legio.examples.compute.ClosingRecovery;
import io.fginc.legio.examples.compute.Deploy;
import io.fginc.legio.examples.compute.Detached;
import io.fginc.legio.examples.compute.DetachedPayments;
import io.fginc.legio.examples.compute.DetachedVar;
import io.fginc.legio.examples.compute.Durable;
import io.fginc.legio.examples.compute.DurableClosing;
import io.fginc.legio.examples.compute.DurableCommand;
import io.fginc.legio.examples.compute.ExecutorDemo;
import io.fginc.legio.examples.compute.ExecutorServiceDemo;
import io.fginc.legio.examples.compute.JobPublicationDemo;
import io.fginc.legio.examples.compute.Periodic;
import io.fginc.legio.examples.compute.Plan;
import io.fginc.legio.examples.compute.Python;
import io.fginc.legio.examples.compute.Schedules;
import io.fginc.legio.examples.compute.Singleton;
import io.fginc.legio.examples.compute.TaskFailoverDemo;
import io.fginc.legio.examples.compute.VarDemo;
import io.fginc.legio.examples.cp.RaftDemo;
import io.fginc.legio.examples.crypto.EncryptionDemo;
import io.fginc.legio.examples.dataset.DatasetActionsDemo;
import io.fginc.legio.examples.dataset.DatasetAdaptiveDemo;
import io.fginc.legio.examples.dataset.DatasetCacheDemo;
import io.fginc.legio.examples.dataset.DatasetCopartitionDemo;
import io.fginc.legio.examples.dataset.DatasetDemo;
import io.fginc.legio.examples.dataset.DatasetIoDemo;
import io.fginc.legio.examples.dataset.DatasetJobsDemo;
import io.fginc.legio.examples.dataset.DatasetLocalityDemo;
import io.fginc.legio.examples.dataset.DatasetSharedDemo;
import io.fginc.legio.examples.dataset.DistributedStreamDemo;
import io.fginc.legio.examples.dataset.ShuffleDemo;
import io.fginc.legio.examples.dataset.SqlParquetDemo;
import io.fginc.legio.examples.files.BlockStatsDemo;
import io.fginc.legio.examples.files.DedupDemo;
import io.fginc.legio.examples.files.DirectoryDemo;
import io.fginc.legio.examples.files.DiskBlocksDemo;
import io.fginc.legio.examples.files.FileCopiesDemo;
import io.fginc.legio.examples.files.FilesDemo;
import io.fginc.legio.examples.map.AffinityDemo;
import io.fginc.legio.examples.map.EntryListenerDemo;
import io.fginc.legio.examples.map.EntryProcessorDemo;
import io.fginc.legio.examples.map.ExpiryDemo;
import io.fginc.legio.examples.map.MapDemo;
import io.fginc.legio.examples.map.MapStoreDemo;
import io.fginc.legio.examples.map.NearCacheDemo;
import io.fginc.legio.examples.map.OffHeapDemo;
import io.fginc.legio.examples.map.QueryDemo;
import io.fginc.legio.examples.metrics.MetricsDemo;
import io.fginc.legio.examples.rostra.Rostra;
import io.fginc.legio.examples.security.ClientRightsDemo;
import io.fginc.legio.examples.security.SecureClusterDemo;
import io.fginc.legio.examples.security.ServerExtensionDemo;
import io.fginc.legio.examples.serial.SerializerDemo;
import io.fginc.legio.examples.stream.StreamExactlyOnceDemo;
import io.fginc.legio.examples.stream.StreamIoDemo;
import io.fginc.legio.examples.stream.StreamWindowsDemo;
import io.fginc.legio.examples.structures.CustomerOrders;
import io.fginc.legio.examples.structures.DeliverySteps;
import io.fginc.legio.examples.structures.LocalPrices;
import io.fginc.legio.examples.structures.NewsFeed;
import io.fginc.legio.examples.structures.ObjectLifecycle;
import io.fginc.legio.examples.structures.OrderedIds;
import io.fginc.legio.examples.structures.SalesCounter;
import io.fginc.legio.examples.structures.SensorReadings;
import io.fginc.legio.examples.structures.SharedTags;
import io.fginc.legio.examples.structures.WorkQueue;
import io.fginc.legio.examples.web.WebConsole;
import io.fginc.legio.examples.workflow.ParcelWorkflow;
import io.fginc.legio.examples.workflow.SalesFile;
import java.util.List;
import java.util.Optional;

/**
 * The demos of Legio, one per key feature, and their launcher:
 * {@code ./gradlew demo} lists them, {@code ./gradlew demo -Pdemo=<name>} runs one, {@code -Pdemo=all}
 * runs them all ({@code ./gradlew :legio-examples:run} is the same task).
 *
 * <p>A new feature adds its demo here, one line in {@link #ALL}: a class in
 * {@code io.fginc.legio.examples.<domain>} with a static {@code run(DemoOutput)}, and a {@code main} that
 * calls {@code Demos.main("<name>")}. The smoke test runs every demo of this list.
 */
public final class Demos {

    /** Every demo, in the order of the list and of {@code -Pdemo=all}. Names are unique. */
    public static final List<Demo> ALL = List.of(
            new Demo("map", "Distributed map: put/get from two nodes, ConcurrentMap operations, records", MapDemo::run),
            new Demo(
                    "entry-processor",
                    "Entry processors: atomic read-modify-write on the key's primary, one round trip",
                    EntryProcessorDemo::run),
            new Demo(
                    "affinity",
                    "Affinity keys: a customer and its orders in one partition, a task totals them locally",
                    AffinityDemo::run),
            new Demo(
                    "mapstore",
                    "MapStore on an H2 table: read-through, write-through refusal, write-behind batches, loadAll",
                    MapStoreDemo::run),
            new Demo(
                    "queries",
                    "Distributed queries: predicates, indexes, projections and aggregations run where the data is",
                    QueryDemo::run),
            new Demo("merkle", "Restore a silently lost copy by comparing Merkle trees", MerkleDemo::run),
            new Demo("expiry", "Time to live, max idle, eviction over a maximum size, and MapStats", ExpiryDemo::run),
            new Demo(
                    "offheap",
                    "Maps in native memory, outside the heap: bounded per member, eviction or refusal at the bound",
                    OffHeapDemo::run),
            new Demo(
                    "listeners",
                    "Entry listeners: every change in order, local listeners, no loss while a node leaves",
                    EntryListenerDemo::run),
            new Demo(
                    "near-cache",
                    "Near cache: reads answered from the reader's memory, invalidated by the primaries",
                    NearCacheDemo::run),
            new Demo(
                    "spring-cache",
                    "Spring @Cacheable on Legio: two instances share their cache, one computation for sync, TTL, a member killed",
                    io.fginc.legio.examples.spring.SpringCacheDemo::run),
            new Demo(
                    "jcache",
                    "JCache (javax.cache): a cache shared by the nodes, expiry, listeners, an atomic EntryProcessor, a node killed",
                    JCacheDemo::run),
            new Demo(
                    "serializers",
                    "Compact records and enums, a custom TypeSerializer, schema evolution",
                    SerializerDemo::run),
            new Demo(
                    "redundancy",
                    "A node is killed, the data stays: redundancy SAFE, AT_RISK, SAFE again",
                    RedundancyDemo::run),
            new Demo(
                    "restart",
                    "A node restarts on its data directory: same member, higher generation, data caught up",
                    RestartDemo::run),
            new Demo(
                    "persistence",
                    "Persistent maps: kill -9 of every data member, all restart, every entry is back",
                    PersistenceDemo::run),
            new Demo(
                    "backup",
                    "Backup of the persistent maps while a client writes, restored into another cluster",
                    BackupDemo::run),
            new Demo("rolling", "Attendre SAFE avant le prochain arrêt", RollingDemo::run),
            new Demo("wire", "Relier deux générations du protocole TCP", WireDemo::run),
            new Demo("baseline", "Réserver les partitions pendant un redémarrage", BaselineDemo::run),
            new Demo(
                    "topology",
                    "Copies in distinct zones and hosts: a whole zone is lost, no entry is",
                    TopologyDemo::run),
            new Demo("states", "Geler le placement puis passer en lecture seule", StatesDemo::run),
            new Demo("consistency", "Choose ONE, QUORUM or ALL for one operation", ConsistencyDemo::run),
            new Demo(
                    "split-heal",
                    "A 2 | 3 network cut with writes on both sides: after the heal, no write lost",
                    SplitHealDemo::run),
            new Demo(
                    "split-brain",
                    "Split-brain protection: after a 2 | 3 cut, only the side with 3 members writes the map",
                    SplitBrainDemo::run),
            new Demo(
                    "cp-lock",
                    "CP fenced lock: the holder dies, the next owner gets a higher token, the old token is refused",
                    io.fginc.legio.examples.cp.CpLockDemo::run),
            new Demo(
                    "conflicts",
                    "Conflict resolver: carts written on both sides of a cut keep every item after the heal",
                    ConflictResolverDemo::run),
            new Demo("lite", "A lite member: an application that is a member but stores nothing", LiteMemberDemo::run),
            new Demo(
                    "cp-raft",
                    "CP subsystem: the Raft leader stops, a new one is elected, nothing committed is lost",
                    RaftDemo::run),
            new Demo(
                    "cp-transactions",
                    "CP map transactions: concurrent transfers keep an exact total while the Raft leader is killed",
                    io.fginc.legio.examples.cp.CpTransactionsDemo::run),
            new Demo(
                    "cp-semaphore",
                    "CP semaphore: a shared limit raised, lowered and suspended while jobs use it",
                    io.fginc.legio.examples.cp.SemaphorePermitsDemo::run),
            new Demo(
                    "cp-reference",
                    "CP atomic reference: concurrent publications of a price grid, a single one accepted",
                    io.fginc.legio.examples.cp.AtomicReferenceDemo::run),
            new Demo(
                    "cp-latch",
                    "CP count down latch: a report waits for three loads, also through a change of Raft leader",
                    io.fginc.legio.examples.cp.CountDownLatchDemo::run),
            new Demo("metrics", "JMX, Prometheus and OpenTelemetry traces", MetricsDemo::run),
            new Demo("files", "Shared files: streams, Files.copy to legio:/, move, list", FilesDemo::run),
            new Demo(
                    "directories",
                    "A whole directory moved atomically, a directory listed without scanning the tree",
                    DirectoryDemo::run),
            new Demo(
                    "files-on-disk",
                    "File blocks on disk: memory vs disk throughput, a restart keeps its blocks, a damaged block is repaired",
                    DiskBlocksDemo::run),
            new Demo(
                    "files-dedup",
                    "Deduplicated blocks: nightly snapshots take the space of what changed, freed with their last file",
                    DedupDemo::run),
            new Demo(
                    "files-stats",
                    "Block statistics: blocks and bytes on each member's disk, shared blocks, deduplication ratio",
                    BlockStatsDemo::run),
            new Demo(
                    "files-copies",
                    "Copies of a file: a confirmed upload survives the loss of a node, a missing copy refuses it",
                    FileCopiesDemo::run),
            new Demo(
                    "encryption",
                    "Client-side encryption: storage nodes see ciphertext only, key rotation, encrypted files",
                    EncryptionDemo::run),
            new Demo(
                    "secure-cluster",
                    "Mutual TLS and a cluster secret: a node with the wrong secret stays out",
                    SecureClusterDemo::run),
            new Demo("client-rights", "HTTP client identities and map permissions", ClientRightsDemo::run),
            new Demo(
                    "server-extension",
                    "Extend legio-server: a sign-in and an audit from an outside module",
                    ServerExtensionDemo::run),
            new Demo("payments", "Total des paiements après l’arrêt du client", DetachedPayments::run),
            new Demo(
                    "compute",
                    "ClusterExecutor: submit, submitToKeyOwner, broadcast, map/reduce aggregate",
                    ExecutorDemo::run),
            new Demo(
                    "executor-service",
                    "ExecutorService: same callables locally and on two data JVMs from a lite member",
                    ExecutorServiceDemo::run),
            new Demo(
                    "failover",
                    "A task whose node is killed runs again on another node (at least once)",
                    TaskFailoverDemo::run),
            new Demo(
                    "var",
                    "Monte Carlo VaR of 10,000 positions computed where they live: same result in one thread, after a node dies",
                    VarDemo::run),
            new Demo(
                    "batch-monte-carlo",
                    "Monte Carlo par lots, un million d’indices et une référence séquentielle",
                    BatchMonteCarlo::run),
            new Demo("var-detached", "VaR et Expected Shortfall après l’arrêt du client", DetachedVar::run),
            new Demo("durable-batch", "Code et positions figés avant une clôture durable", DurableClosing::run),
            new Demo(
                    "durable-command",
                    "Une clôture lancée par la commande legio sur trois serveurs tués en plein calcul",
                    DurableCommand::run),
            new Demo(
                    "batch-recovery",
                    "Clôture reprise après un arrêt, puis sur des machines neuves",
                    ClosingRecovery::run),
            new Demo(
                    "workflow",
                    "Batch, Dataset et export enchaînés, repris après l’arrêt de tous les membres",
                    ParcelWorkflow::run),
            new Demo(
                    "workflow-yaml",
                    "Un workflow décrit dans un fichier YAML : lire un CSV, filtrer, additionner, écrire",
                    SalesFile::run),
            new Demo(
                    "dataset",
                    "Datasets: lazy plan cut into stages, word count, totals saved to a map, join",
                    DatasetDemo::run),
            new Demo(
                    "distributed-stream",
                    "Sum positive payments on the primaries with a Stream-style Dataset pipeline",
                    DistributedStreamDemo::run),
            new Demo(
                    "dataset-actions",
                    "Dataset actions: read a prefix, stop at a match, repeat a sample with a fixed seed",
                    DatasetActionsDemo::run),
            new Demo(
                    "dataset-locality",
                    "Datasets: each task runs where its input is, a shuffle aligned with the maps read locally",
                    DatasetLocalityDemo::run),
            new Demo(
                    "dataset-copartition",
                    "Datasets: two maps keyed alike join without shuffle, each partition on its primary",
                    DatasetCopartitionDemo::run),
            new Demo(
                    "dataset-shared",
                    "Dataset shared variables: a broadcast lookup table, accumulators counted once per partition",
                    DatasetSharedDemo::run),
            new Demo(
                    "dataset-cache",
                    "Datasets: cache() stores a dataset in the cluster, the next actions read it back",
                    DatasetCacheDemo::run),
            new Demo(
                    "dataset-shuffle",
                    "Datasets: sorted shuffle spilled to disk, lost outputs computed again from the lineage",
                    ShuffleDemo::run),
            new Demo(
                    "dataset-jobs",
                    "Dataset jobs listed from any member and in the web console: stages, tasks, errors",
                    DatasetJobsDemo::run),
            new Demo(
                    "dataset-adaptive",
                    "Datasets: a late task copied elsewhere, a skewed partition split, small ones read together",
                    DatasetAdaptiveDemo::run),
            new Demo(
                    "dataset-io",
                    "Datasets read and written outside: Parquet row groups skipped by a pushed filter, JDBC, CSV",
                    DatasetIoDemo::run),
            new Demo(
                    "sql-parquet",
                    "Charger un fichier Parquet sur trois nœuds, puis en faire la synthèse en SQL",
                    SqlParquetDemo::run),
            new Demo(
                    "stream-windows",
                    "Streams: clicks counted per page and minute of event time, late clicks set aside, sessions",
                    StreamWindowsDemo::run),
            new Demo(
                    "stream-exactly-once",
                    "Streams: checkpoints and a transactional sink, a member killed mid-stream, each element written once",
                    StreamExactlyOnceDemo::run),
            new Demo(
                    "stream-io",
                    "Streams read and written outside: a Legio topic to rolling files, committed whole, and back",
                    StreamIoDemo::run),
            new Demo("plan", "Reprise par étape", Plan::run),
            new Demo("durable", "File répliquée et résultat après départ", Durable::run),
            new Demo("detached", "Calcul détaché : le client s’arrête dès le reçu", Detached::run),
            new Demo("publication", "Relire un rapport depuis une nouvelle JVM autorisée", JobPublicationDemo::run),
            new Demo("cron", "Une exécution par échéance", Periodic::run),
            new Demo("schedules", "Calendrier UTC, fréquence fixe, délai fixe et tâche différée", Schedules::run),
            new Demo("service", "Bascule du singleton", Singleton::run),
            new Demo("deploy", "Applications déployées : isolées, listées, retirées, nettoyées", Deploy::run),
            new Demo("python", "Expression GraalPy", Python::run),
            new Demo("arrow", "CPython, NumPy et pandas", Arrow::run),
            new Demo("client-v1", "Protocole HTTP ouvert sans SDK", ProtocolDemo::run),
            new Demo("nuntius", "Client sans adhésion", Client::run),
            new Demo("doctor", "Diagnostiquer une copie manquante puis vérifier son retour", DoctorDemo::run),
            new Demo("replicated-map", "Replicated map: every member reads its own full copy", LocalPrices::run),
            new Demo("queue", "Shared FIFO queue between a producer and a consumer", WorkQueue::run),
            new Demo(
                    "topic", "Reliable topic: a subscription resumes on another member, then listeners", NewsFeed::run),
            new Demo("ring-buffer", "Ring buffer: two readers of a bounded log, one too slow", SensorReadings::run),
            new Demo("counter", "CRDT counter: contributions of two members add up", SalesCounter::run),
            new Demo("set", "CRDT set: additions of two members merge", SharedTags::run),
            new Demo("multimap", "MultiMap: several distinct values under one key", CustomerOrders::run),
            new Demo(
                    "list",
                    "Ordered list: two members change it by index, then read it page by page",
                    DeliverySteps::run),
            new Demo("objects", "Named objects: listed, measured, destroyed, then used again", ObjectLifecycle::run),
            new Demo("ids", "Unique ids that sort by creation time", OrderedIds::run),
            new Demo("rostra", "Rostra: interactive chat, polls and files [--lan] [--no-browser]", Rostra::run),
            new Demo(
                    "web-console",
                    "Web consoles of two nodes, linked to each other: cluster, partitions, maps (encrypted ones too), files",
                    WebConsole::run));

    /**
     * System property giving the level of the nodes' logs, read by {@code legio-examples-logback.xml}:
     * {@code warn} (default), {@code info}, {@code debug}...
     */
    static final String LOGS_PROPERTY = "legio.examples.logs";

    static final String DEFAULT_LOGS = "warn";

    /**
     * System property naming the Logback configuration; the build sets it, {@link #main} sets it when
     * nobody did (a demo's {@code main} run from an IDE), child JVMs inherit it.
     */
    static final String LOGBACK_PROPERTY = "logback.configurationFile";

    /** The demos' Logback configuration, a resource of this module. */
    static final String LOGBACK_CONFIGURATION = "legio-examples-logback.xml";

    private Demos() {}

    /**
     * No argument: lists the demos. {@code <name>}: runs that demo. {@code all}: runs every demo.
     * {@code --web}: starts the local gallery.
     * Everything goes through the logger: what the demos show, as plain lines on standard output;
     * the nodes' logs on standard error.
     */
    public static void main(String... args) throws Exception {
        // Before the first logger: legio-server, on the class path, brings a logback.xml of its own.
        if (System.getProperty(LOGBACK_PROPERTY, "").isEmpty()) {
            System.setProperty(LOGBACK_PROPERTY, LOGBACK_CONFIGURATION);
        }
        DemoOutput out = new DemoOutput();
        if (args.length == 0) {
            list(out);
            return;
        }
        if (args[0].equals("--web")) {
            DemoWeb.serve(out);
            return;
        }
        if (args[0].equals("rostra")) {
            Rostra.serve(out, List.of(args).subList(1, args.length));
            return;
        }
        List<Demo> chosen =
                args[0].equals("all") ? ALL : find(args[0]).map(List::of).orElse(List.of());
        if (chosen.isEmpty()) {
            out.error("No demo named '" + args[0] + "'.");
            list(out);
            System.exit(2);
        }
        for (Demo demo : chosen) {
            run(demo, out);
        }
    }

    /** The demo with this name. */
    public static Optional<Demo> find(String name) {
        return ALL.stream().filter(d -> d.name().equals(name)).findFirst();
    }

    /** Runs {@code demo}, between a title line and a line with its duration. */
    public static void run(Demo demo, DemoOutput out) throws Exception {
        out.println("Demo " + demo.name() + ": " + demo.description());
        long start = System.nanoTime();
        demo.body().run(out);
        out.println();
        out.printf("Demo %s done in %.1f s", demo.name(), (System.nanoTime() - start) / 1e9);
    }

    /** Writes the list of demos and how to run them. */
    public static void list(DemoOutput out) {
        int width = ALL.stream().mapToInt(d -> d.name().length()).max().orElse(0);
        out.println(
                "Legio demos. Run one: ./gradlew demo -Pdemo=<name> or legio-demo <name>; the name all runs them all");
        for (Demo demo : ALL) {
            out.printf("  %-" + width + "s  %s", demo.name(), demo.description());
        }
    }
}
