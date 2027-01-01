package io.fginc.legio.sim;

import io.fginc.legio.LegioAccess;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.internal.node.Machine;
import io.fginc.legio.internal.node.Node;
import io.fginc.legio.internal.partition.DigestChecks;
import io.fginc.legio.internal.store.MemoryBlockStore;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/**
 * A cluster of Legio nodes in one JVM, on a simulated network, in virtual time, replayed exactly
 * from a seed. Every node is a real {@link Node} with its real services; only its machine (threads,
 * timers, randomness), its clock and its network are simulated.
 *
 * <pre>{@code
 * try (Simulation sim = Simulation.builder(seed).build()) {
 *     SimNode a = sim.start();
 *     SimNode b = sim.start();
 *     sim.awaitMembers(2, a, b);
 *     a.map("m").put("k", "v");
 *     sim.partition(List.of(a), List.of(b));
 *     sim.runFor(Duration.ofSeconds(10));
 *     sim.heal();
 * }
 * }</pre>
 *
 * Use it from the thread that built it; {@link Seeds} runs a scenario over many seeds and names the
 * seed of a failure. Hosts are named {@code node-1}, {@code node-2}... in start order; every node
 * listens on port 5701 and finds the others as multicast would. Nodes use the default timings
 * (probe 1 s, suspicion timeout 5 s...): virtual seconds cost nothing.
 */
public final class Simulation implements AutoCloseable {

    private volatile boolean checkDigests = true;
    private final long seed;
    private final SplittableRandom random;
    private final SimScheduler scheduler;
    private final SimNetwork network;
    private final Capability defaultService;
    private final UnaryOperator<LegioConfig.Builder> configuration;
    private final Map<String, UnaryOperator<LegioConfig.Builder>> hostConfigurations;
    private final Duration clockSkew;
    private int hosts;
    private final List<SimNode> nodes = new ArrayList<>();
    /** The identity each host keeps across restarts: its "data directory". */
    private final Map<String, String> identities = new HashMap<>();
    /** With {@link Builder#persistentBlocks()}: the file blocks each host keeps across restarts, its "disk". */
    private final Map<String, MemoryBlockStore> disks = new HashMap<>();
    /** The disk of each host, kept across restarts: where its persistent maps go. */
    private final Map<String, SimDisk> machineDisks = new HashMap<>();

    private final boolean persistentBlocks;

    private Simulation(Builder builder) {
        this.defaultService = builder.defaultService;
        this.seed = builder.seed;
        this.random = new SplittableRandom(seed);
        this.scheduler = new SimScheduler(random.split(), builder.diskTime);
        this.network = new SimNetwork(scheduler, random.split());
        this.network.latency(builder.minLatency, builder.maxLatency);
        this.network.lossRate(builder.lossRate);
        this.network.bandwidth(builder.bandwidth);
        this.configuration = builder.configuration;
        this.hostConfigurations = Map.copyOf(builder.hostConfigurations);
        this.clockSkew = builder.clockSkew;
        this.persistentBlocks = builder.persistentBlocks;
    }

    /** A simulation whose every choice derives from {@code seed}. */
    public static Builder builder(long seed) {
        return new Builder(seed);
    }

    public long seed() {
        return seed;
    }

    public SimNetwork network() {
        return network;
    }

    public SimScheduler scheduler() {
        return scheduler;
    }

    /** Starts a node on a new host and returns once it has joined a cluster or formed one. */
    public SimNode start() {
        return start(nextHost());
    }

    /** Draw a fresh data member whose id exercises the placement required by a simulation. */
    SimNode startMatching(Predicate<Member> placement) {
        String host = nextHost();
        for (int attempt = 0; attempt < 100; attempt++) {
            String id = newUuid();
            if (placement.test(new Member(id, host, LegioConfig.DEFAULT_PORT, false))) {
                identities.put(host, id);
                return start(host);
            }
        }
        throw new AssertionError("Could not draw a member for the required placement");
    }

    /**
     * Starts a node on {@code host}. A host whose node crashed or left gets a new process with the
     * same identity (uuid), as a node restarted on its data directory: the same member, with a
     * higher generation. {@link #startAnew} gives it a new identity instead.
     */
    public SimNode start(String host) {
        String id = identities.computeIfAbsent(host, h -> newUuid());
        SimScheduler.Group group = scheduler.group(host);
        Node node = new Node(
                config(host, id, group), new Machine(group, random.split(), disk(host)), LegioAccess.queries());
        DigestChecks.follow(node.tracked(), node.partitions().partitionCount());
        LegioNode legio = LegioAccess.start(node);
        SimNode started = new SimNode(host, node, legio, group);
        synchronized (nodes) {
            nodes.add(started);
        }
        return started;
    }

    /** Starts a node on a new host with the identity of {@code host}, as a data directory moved to another machine. */
    public SimNode startElsewhere(String host) {
        String elsewhere = nextHost();
        identities.put(elsewhere, identities.get(host));
        return start(elsewhere);
    }

    /** Starts a node on {@code host} with a new identity, as a process whose data directory was wiped. */
    public SimNode startAnew(String host) {
        identities.remove(host);
        return start(host);
    }

    /**
     * The file blocks {@code host} keeps across restarts, with {@link Builder#persistentBlocks()}:
     * a test may damage them as a failing disk would.
     */
    public MemoryBlockStore blocks(String host) {
        synchronized (disks) {
            return disks.get(host);
        }
    }

    /**
     * The disk of {@code host}: its persistent maps, in {@value #MAPS_DIR}, survive a crash and
     * restart; {@link SimDisk#powerLoss} cuts its power in between.
     */
    public SimDisk disk(String host) {
        synchronized (machineDisks) {
            return machineDisks.computeIfAbsent(host, h -> new SimDisk());
        }
    }

    /** Cuts the power of {@code host}'s machine, after its node crashed: what it did not sync is partly lost. */
    public void powerLoss(String host) {
        disk(host).powerLoss(random.split());
    }

    /** Replaces the disk of {@code host}, after its node crashed: a new machine under the same identity. */
    public void replaceDisk(String host) {
        synchronized (machineDisks) {
            machineDisks.put(host, new SimDisk());
        }
    }

    /** Where every simulated node keeps its persistent maps, on its own {@link #disk}. */
    public static final String MAPS_DIR = "/data/maps";

    /** Starts {@code count} nodes at the same virtual instant, each in its own task; returns when all are up. */
    public List<SimNode> startTogether(int count) {
        SimNode[] started = new SimNode[count];
        SimScheduler.Group starter = scheduler.group("test");
        for (int i = 0; i < count; i++) {
            int index = i;
            String host = nextHost();
            starter.execute("start " + host, () -> started[index] = start(host));
        }
        scheduler.runUntil(() -> Arrays.stream(started).allMatch(Objects::nonNull));
        return List.of(started);
    }

    /** Runs the cluster for {@code duration} of virtual time. */
    public void runFor(Duration duration) {
        scheduler.runFor(duration);
    }

    /** Runs the cluster until {@code condition} holds; fails after {@code within} of virtual time. */
    public void await(String what, BooleanSupplier condition, Duration within) {
        boolean[] expired = {false};
        SimScheduler.Event deadline = scheduler.at(null, within, "deadline " + what, () -> expired[0] = true);
        try {
            scheduler.runUntil(() -> expired[0] || condition.getAsBoolean());
        } finally {
            deadline.cancelled = true;
        }
        if (!condition.getAsBoolean()) {
            throw new AssertionError("Still false after " + within + " of virtual time: " + what);
        }
    }

    /** Runs the cluster until {@code future} completes, then returns its value; fails after {@code within} of virtual time. */
    public <T> T result(CompletableFuture<T> future, Duration within) {
        await("a result", future::isDone, within);
        return future.join();
    }

    /** All stream workers have joined and announced the same protocol. */
    public void awaitStreamWorkers(int count, SimNode... nodes) {
        awaitMembers(count, nodes);
        await(
                "stream service announcements",
                () -> Arrays.stream(nodes)
                        .allMatch(n -> n.node()
                                        .services()
                                        .targets(io.fginc.legio.stream.api.Streams.SERVICE)
                                        .size()
                                == count),
                Duration.ofSeconds(30));
    }

    /** The workers of a homogeneous compute cluster have joined and published both capabilities. */
    public void awaitWorkers(int count, SimNode... nodes) {
        awaitMembers(count, nodes);
        await(
                "service announcements",
                () -> java.util.Arrays.stream(nodes)
                        .allMatch(n -> n.node()
                                                .services()
                                                .targets(io.fginc.legio.dataset.api.Datasets.SERVICE)
                                                .size()
                                        == count
                                && n.node()
                                                .services()
                                                .targets(io.fginc.legio.ClusterExecutor.SERVICE)
                                                .size()
                                        == count),
                Duration.ofSeconds(30));
    }

    /** Waits until each of {@code nodes} is ready and counts exactly {@code count} members. */
    public void awaitMembers(int count, SimNode... members) {
        try {
            await(
                    count + " members on " + Arrays.toString(members),
                    () -> {
                        for (SimNode n : members) {
                            if (!n.isReady() || n.members().size() != count) {
                                return false;
                            }
                        }
                        return true;
                    },
                    Duration.ofMinutes(2));
        } catch (AssertionError e) {
            StringBuilder views = new StringBuilder(e.getMessage());
            for (SimNode n : members) {
                views.append("\n  ").append(n).append(n.isReady() ? " sees " + n.members() : " is not ready");
            }
            throw new AssertionError(views.toString(), e);
        }
    }

    /** Cuts every link between the two sides. */
    public void partition(List<SimNode> side, List<SimNode> other) {
        network.partition(
                side.stream().map(SimNode::host).toList(),
                other.stream().map(SimNode::host).toList());
    }

    /** Restores every cut link. */
    public void heal() {
        network.heal();
    }

    /** Seed, virtual time and last steps: what a failure report needs. */
    public String describe() {
        return "seed " + seed + ", virtual time " + scheduler.elapsed() + ", last steps:\n" + scheduler.recentSteps();
    }

    /**
     * For a scenario that changes entries in a store behind the back of its node: {@link #close} then does not
     * check the digests of the nodes, wrong until the next comparison that reads the partition whole.
     */
    public void storesChangedByTheTest() {
        checkDigests = false;
    }

    /**
     * Ends the tasks still alive; the nodes are not shut down, the whole simulation just stops. Their
     * file systems are detached, so that {@code legio:} URIs no longer find these nodes. Fails when the
     * digests a running node keeps for the comparison of copies are not those of its entries, however the writes,
     * migrations, expirations and restarts of the scenario followed one another.
     */
    @Override
    public void close() {
        scheduler.halt();
        synchronized (nodes) {
            nodes.forEach(SimNode::detachFileSystem);
            if (!checkDigests) return;
            for (SimNode n : nodes) {
                if (n.stopped()) continue;
                DigestChecks.check(n.node().tracked(), n.node().partitions().partitionCount(), n + ", seed " + seed);
            }
        }
    }

    private String nextHost() {
        return "node-" + ++hosts;
    }

    private String newUuid() {
        return new UUID(
                        (random.nextLong() & ~0xF000L) | 0x4000L,
                        (random.nextLong() & ~(0xC000L << 48)) | (0x8000L << 48))
                .toString();
    }

    private LegioConfig config(String host, String id, SimScheduler.Group group) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName("sim")
                .nodeId(id)
                .bindAddress(host)
                .publicAddress(host)
                .port(LegioConfig.DEFAULT_PORT)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .transportFactory(network.transports(group))
                .discovery(network.discovery())
                .persistenceDir(java.nio.file.Path.of(MAPS_DIR))
                .clock(clockSkew.isZero() ? scheduler.clock() : new SkewedClock(scheduler.clock(), skew()));
        if (defaultService != null) builder.service(defaultService);
        if (persistentBlocks) {
            builder.blockStore(() -> {
                synchronized (disks) {
                    return disks.computeIfAbsent(host, h -> new MemoryBlockStore());
                }
            });
        }
        return hostConfigurations
                .getOrDefault(host, UnaryOperator.identity())
                .apply(configuration.apply(builder))
                .build();
    }

    /** A machine clock off by up to {@code clockSkew}, either way. */
    private Duration skew() {
        long max = clockSkew.toMillis();
        return Duration.ofMillis(random.nextLong(-max, max + 1));
    }

    /** The virtual clock, read on a machine whose wall clock is off by {@code offset}. */
    record SkewedClock(Clock clock, Duration offset) implements Clock {
        @Override
        public long millis() {
            return clock.millis() + offset.toMillis();
        }

        @Override
        public long nanos() {
            return clock.nanos();
        }
    }

    /** Settings of a simulation. */
    public static final class Builder {
        private final long seed;
        private Duration minLatency = Duration.ofMillis(1).dividedBy(10);
        private Duration maxLatency = Duration.ofMillis(2);
        private double lossRate;
        private long bandwidth;
        private Duration diskTime = Duration.ZERO;
        private Capability defaultService = io.fginc.legio.dataset.api.Datasets.SERVICE;

        /** Run stream scenarios without making storage and dataset scenarios depend on the stream jar. */
        public Builder streamWorkers() {
            defaultService = io.fginc.legio.stream.api.Streams.SERVICE;
            return this;
        }

        public Builder mapsOnly() {
            defaultService = null;
            return this;
        }

        private UnaryOperator<LegioConfig.Builder> configuration = UnaryOperator.identity();
        private final Map<String, UnaryOperator<LegioConfig.Builder>> hostConfigurations = new HashMap<>();
        private Duration clockSkew = Duration.ZERO;
        private boolean persistentBlocks;

        private Builder(long seed) {
            this.seed = seed;
        }

        /** One-way delay of each message, uniform in {@code [min, max]}; default 0.1 to 2 ms, a LAN. */
        public Builder latency(Duration min, Duration max) {
            minLatency = min;
            maxLatency = max;
            return this;
        }

        /** Share of messages lost; default 0. */
        public Builder lossRate(double rate) {
            lossRate = rate;
            return this;
        }

        /** Bytes per second of each one-way link between two hosts; default 0, no limit. */
        public Builder bandwidth(long bytesPerSecond) {
            bandwidth = bytesPerSecond;
            return this;
        }

        /**
         * Shared syncs and snapshots of the persistent maps take a random time up to {@code max}, during which
         * the node goes on and may crash; default 0.
         */
        public Builder diskTime(Duration max) {
            diskTime = Objects.requireNonNull(max);
            return this;
        }

        /**
         * Each node's wall clock ({@code Clock.millis}) is off by a random amount up to {@code max},
         * ahead or behind, as unsynchronized machines; default none. Monotonic time is not affected.
         */
        public Builder clockSkew(Duration max) {
            clockSkew = Objects.requireNonNull(max);
            return this;
        }

        /**
         * Each host keeps its file blocks across a crash and restart, as on a disk: a node restarted
         * on a host finds the blocks its previous process held. Default: a fresh store at each start.
         */
        public Builder persistentBlocks() {
            persistentBlocks = true;
            return this;
        }

        /** Adjusts every node's configuration after the simulation's own settings (network, clock, host). */
        public Builder nodes(UnaryOperator<LegioConfig.Builder> adjust) {
            configuration = Objects.requireNonNull(adjust);
            return this;
        }

        /**
         * Adjusts the configuration of the nodes started on {@code host} ({@code node-1}, {@code
         * node-2}... in start order), after {@link #nodes}: a cluster whose members disagree.
         */
        public Builder node(String host, UnaryOperator<LegioConfig.Builder> adjust) {
            hostConfigurations.put(host, Objects.requireNonNull(adjust));
            return this;
        }

        public Simulation build() {
            return new Simulation(this);
        }
    }
}
