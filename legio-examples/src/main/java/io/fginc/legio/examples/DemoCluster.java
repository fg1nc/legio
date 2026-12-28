package io.fginc.legio.examples;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.Topology;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/**
 * The nodes of one demo: a cluster of its own (random name, so that two demos never meet), on free
 * ports of 127.0.0.1, each node seeded with every port of the cluster, multicast off. {@link #close()}
 * stops every node it started.
 *
 * <p>A node keeps no identity on disk ({@code persistIdentity(false)}): a demo that shows a restart
 * gives its nodes a data directory ({@code start(i, config -> config.persistIdentity(true).dataDir(...))}).
 *
 * <p>Failures are detected within about a second (probe every 200 ms, suspicion 1 s) instead of
 * the 5 s of the defaults, so that the demos where a node dies stay short.
 *
 * <pre>{@code
 * try (DemoCluster cluster = DemoCluster.withSlots(2)) {
 *     LegioNode a = cluster.start(0);
 *     LegioNode b = cluster.start(1, config -> config.liteMember(true));
 *     cluster.awaitMembers(2, a, b);
 *     ...
 * }
 * }</pre>
 */
public final class DemoCluster implements AutoCloseable {

    private final String name = "demo-" + UUID.randomUUID();
    private final int[] ports;
    private final List<LegioNode> nodes = new CopyOnWriteArrayList<>();
    private final List<ChildNode> children = new CopyOnWriteArrayList<>();

    private DemoCluster(int[] ports) {
        this.ports = ports;
    }

    /**
     * A cluster of up to {@code slots} nodes: slot {@code i} is a port reserved for the {@code i}-th
     * node, the same port when a node of that slot is started again.
     */
    public static DemoCluster withSlots(int slots) {
        return new DemoCluster(FreePorts.free(slots));
    }

    /** Starts the node of {@code slot} in this JVM with the demo settings, and waits until it is ready. */
    public LegioNode start(int slot) {
        return start(slot, UnaryOperator.identity());
    }

    /**
     * Starts the node of {@code slot} in this JVM, with the demo settings then {@code settings} (a lite
     * member, map settings, serializers...), and waits until it is ready.
     */
    public LegioNode start(int slot, UnaryOperator<LegioConfig.Builder> settings) {
        LegioNode legio =
                LegioNode.start(settings.apply(config(name, port(slot), ports)).build());
        nodes.add(legio);
        Await.until("node " + slot + " ready", legio::isReady);
        return legio;
    }

    /**
     * Starts the node of {@code slot} in another JVM, with the demo settings, and waits until it is
     * ready. {@link ChildNode#kill()} then makes it die like a crashed machine.
     */
    public ChildNode startInChildJvm(int slot) throws IOException {
        return startInChildJvm(slot, Topology.NONE);
    }

    /** {@link #startInChildJvm(int)} for a node that declares {@code topology} ({@link LegioConfig.Builder#topology}). */
    public ChildNode startInChildJvm(int slot, Topology topology) throws IOException {
        return startInChildJvm(slot, topology, Map.of());
    }

    /**
     * {@link #startInChildJvm(int)} with settings given as {@code LEGIO_*} environment variables
     * ({@link LegioConfig.Builder#environment}), applied after the demo settings: a data directory,
     * persistent maps...
     */
    public ChildNode startInChildJvm(int slot, Map<String, String> environment) throws IOException {
        return startInChildJvm(slot, Topology.NONE, environment);
    }

    /**
     * {@link #startInChildJvm(int, Map)} for several slots at once, and waits until all are ready: as
     * long as the slowest JVM takes to start, not the sum.
     */
    public void startInChildJvms(Map<Integer, Map<String, String>> environments) {
        List<CompletableFuture<Void>> starts = new ArrayList<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            environments.forEach((slot, environment) -> starts.add(CompletableFuture.runAsync(
                    () -> {
                        try {
                            startInChildJvm(slot, environment);
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    },
                    executor)));
        } // every start has ended: a child that did start is known, and closed with the cluster
        starts.forEach(CompletableFuture::join);
    }

    private ChildNode startInChildJvm(int slot, Topology topology, Map<String, String> environment) throws IOException {
        ChildNode child = ChildNode.start(name, port(slot), ports, topology, environment);
        children.add(child);
        return child;
    }

    /**
     * Runs {@code main} in another JVM and returns its exit code. Its first three arguments are for
     * {@link #joinFromChildJvm}, which starts the node of {@code slot} there; {@code arguments} follow.
     */
    public int runInChildJvm(int slot, Class<?> main, String... arguments) throws IOException, InterruptedException {
        List<String> command = ChildNode.command(main);
        command.add(name);
        command.add(Integer.toString(port(slot)));
        command.add(Arrays.stream(ports).mapToObj(Integer::toString).collect(Collectors.joining(",")));
        command.addAll(List.of(arguments));
        Process process = new ProcessBuilder(command)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        try {
            if (!process.waitFor(Await.TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                throw new IllegalStateException(main.getSimpleName() + " still runs in its JVM");
            }
            return process.exitValue();
        } finally {
            process.destroyForcibly();
        }
    }

    /** In a JVM started by {@link #runInChildJvm}: joins the demo's cluster, given the arguments of {@code main}. */
    public static LegioNode joinFromChildJvm(String[] args, UnaryOperator<LegioConfig.Builder> settings) {
        int[] ports =
                Arrays.stream(args[2].split(",")).mapToInt(Integer::parseInt).toArray();
        LegioNode legio = LegioNode.start(settings.apply(config(args[0], Integer.parseInt(args[1]), ports))
                .build());
        Await.until("child node ready", legio::isReady);
        return legio;
    }

    /** Waits until each of {@code nodes} is ready and counts {@code count} members. */
    public void awaitMembers(int count, LegioNode... nodes) {
        Await.until(
                count + " members seen by " + nodes.length + " nodes",
                () -> Arrays.stream(nodes)
                        .allMatch(n -> n.isReady()
                                && n.members().size() == count
                                && n.serviceDirectory()
                                                .targets(io.fginc.legio.stream.api.Streams.SERVICE)
                                                .size()
                                        == count
                                && n.serviceDirectory()
                                                .targets(io.fginc.legio.dataset.api.Datasets.SERVICE)
                                                .size()
                                        == count));
    }

    /**
     * Asks every member for its storage ({@link LegioNode#clusterInfo()}) until the cluster reports
     * {@code redundancy}, and returns that report.
     */
    public static ClusterInfo awaitRedundancy(LegioNode node, Redundancy redundancy) {
        return Await.value("redundancy " + redundancy, () -> {
            ClusterInfo info = node.clusterInfo().join();
            return info.redundancy() == redundancy ? info : null;
        });
    }

    /** The cluster name of this demo's nodes. */
    public String name() {
        return name;
    }

    /** Stops the child JVMs, then the nodes of this JVM, last started first. */
    @Override
    public void close() {
        children.forEach(ChildNode::close);
        List<LegioNode> reversed = new ArrayList<>(nodes);
        Collections.reverse(reversed);
        reversed.forEach(LegioNode::shutdown);
    }

    private int port(int slot) {
        if (slot < 0 || slot >= ports.length) {
            throw new IllegalArgumentException("slot " + slot + " out of 0.." + (ports.length - 1));
        }
        return ports[slot];
    }

    /** The demo settings of a node on {@code port}, seeded with all the {@code ports} of its cluster. */
    static LegioConfig.Builder config(String cluster, int port, int[] ports) {
        LegioConfig.Builder config = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .service(io.fginc.legio.stream.api.Streams.SERVICE)
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .joinWait(Duration.ofMillis(300))
                .probeInterval(Duration.ofMillis(200))
                .probeTimeout(Duration.ofMillis(100))
                .suspicionTimeout(Duration.ofSeconds(1))
                .syncInterval(Duration.ofMillis(500))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(20));
        for (int seed : ports) {
            config.seeds("127.0.0.1:" + seed);
        }
        return config;
    }
}
