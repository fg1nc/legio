package io.fginc.legio.bench;

import com.sun.management.OperatingSystemMXBean;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.profile.InternalProfiler;
import org.openjdk.jmh.results.AggregationPolicy;
import org.openjdk.jmh.results.IterationResult;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.ScalarResult;

/**
 * The few cases that {@code scripts/performance/nightly.py} compares between two revisions. Every score is a
 * time: lower is better. Three members in one JVM, on the loopback; large partitions, one backup.
 *
 * <p>This file is compiled against both revisions. Use the public API that both have, and reach anything
 * internal by reflection inside a {@code @Setup}: a case that a revision lacks then fails alone, and the
 * others are still compared.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(
        value = 1,
        jvmArgs = {"-Xms4g", "-Xmx4g", "-XX:+AlwaysPreTouch", "-XX:ActiveProcessorCount=4"})
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Timeout(time = 3, timeUnit = TimeUnit.MINUTES)
public class Nightly {
    private static final int MEMBERS = 3;
    /** All the processors of the machine, which the measured JVMs are told not to see. */
    private static final int PROCESSORS =
            Integer.getInteger("nightly.processors", Runtime.getRuntime().availableProcessors());

    private static final OperatingSystemMXBean MACHINE =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

    /**
     * Waits until the other programs leave the machine quiet for five seconds, then runs JMH.
     *
     * <p>{@code args}: the processors they may use, the seconds to wait for that (0 measures at once), then
     * JMH's own arguments. Exits with 3, without measuring, when the machine never gets quiet.
     */
    public static void main(String[] args) throws Exception {
        double quiet = Double.parseDouble(args[0]);
        long wait = Long.parseLong(args[1]);
        for (long waited = 0; wait > 0; waited += 5) {
            if (waited >= wait) System.exit(3);
            MACHINE.getCpuLoad(); // the next call covers the time since this one
            Thread.sleep(5_000);
            double busy = MACHINE.getCpuLoad() * PROCESSORS;
            if (busy < quiet) break;
            System.out.printf(Locale.ROOT, "Waiting: other programs use %.1f processors%n", busy);
        }
        List<String> jmh = new ArrayList<>(List.of(args).subList(2, args.length));
        Collections.addAll(
                jmh, "-prof", Others.class.getName(), "-jvmArgsAppend", "-Dnightly.processors=" + PROCESSORS);
        org.openjdk.jmh.Main.main(jmh.toArray(String[]::new));
    }

    /** Three members without any background comparison of copies: the cases run it themselves. */
    @State(Scope.Benchmark)
    public abstract static class Cluster {
        /** With 31 partitions: more than 10 000 entries in each. */
        @Param("400000")
        public int entries;

        final List<LegioNode> members = new ArrayList<>();
        final byte[] value = new byte[100];
        LegioMap<Integer, byte[]> map;

        void start(Duration timeToLive) throws Exception {
            String name = UUID.randomUUID().toString();
            for (int i = 0; i < MEMBERS; i++) {
                int port;
                try (var socket = new ServerSocket(0)) {
                    port = socket.getLocalPort();
                }
                var config = LegioConfig.builder()
                        .clusterName(name)
                        .persistIdentity(false)
                        .banner(false)
                        .multicast(false)
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(port)
                        .partitionCount(31)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ZERO);
                if (timeToLive != null)
                    config.map(
                            "data", MapConfig.builder().timeToLive(timeToLive).build());
                if (i > 0)
                    config.seeds("127.0.0.1:" + members.getFirst().localMember().port());
                members.add(LegioNode.start(config.build()));
            }
            await(
                    60,
                    () -> members.stream()
                            .allMatch(m -> m.isReady() && m.members().size() == MEMBERS));
            map = members.getFirst().memberMap("data");
        }

        /** Writes {@code count} keys, every {@code step}-th from {@code first}. */
        void write(int first, int step, int count) {
            Map<Integer, byte[]> batch = new HashMap<>();
            for (int i = 0; i < count; i++) {
                batch.put(Math.floorMod(first + i * step, entries), value);
                if (batch.size() == 1_000 || i == count - 1) {
                    map.putAll(batch);
                    batch.clear();
                }
            }
        }

        @TearDown
        public void stop() {
            members.reversed().forEach(LegioNode::close);
        }
    }

    @State(Scope.Benchmark)
    public static class Filled extends Cluster {
        private int index;

        @Setup
        public void fill() throws Exception {
            start(null);
            write(0, 1, entries);
            filled();
        }

        /** What a case needs besides the entries. JMH would run a second {@code @Setup} before this one. */
        void filled() throws Exception {}

        /** Goes through the keys in an order that changes partition and member at each call. */
        int key() {
            index = (index + 7_919) % entries;
            return index;
        }
    }

    @Benchmark
    public byte[] get(Filled m) {
        return m.map.get(m.key());
    }

    @Benchmark
    public void set(Filled m) {
        m.map.set(m.key(), m.value);
    }

    /** Reads every entry, page by page. */
    @Benchmark
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public long scan(Filled m) {
        long bytes = 0;
        for (var entry : m.map.entrySet()) bytes += entry.getValue().length;
        if (bytes != 100L * m.entries) throw new IllegalStateException("Missing entries: " + bytes);
        return bytes;
    }

    @State(Scope.Benchmark)
    public static class Copies extends Filled {
        private static final int CHANGES = 1_000;

        private final List<Object> repairs = new ArrayList<>();
        private Method repair;
        private int changed;

        @Override
        void filled() throws Exception {
            for (LegioNode member : members) {
                var inner = LegioNode.class.getDeclaredMethod("node");
                inner.setAccessible(true);
                Object node = inner.invoke(member);
                var field = node.getClass().getDeclaredField("antiEntropy");
                field.setAccessible(true);
                repairs.add(field.get(node));
            }
            repair = repairs.getFirst().getClass().getMethod("repair");
        }

        @Setup(Level.Invocation)
        public void change() {
            changed += CHANGES;
            write(changed, 7_919, CHANGES);
        }
    }

    /** A round of comparison of the copies on every member, after a thousand writes spread over the map. */
    @Benchmark
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Warmup(iterations = 5, time = 2)
    @Measurement(iterations = 5, time = 2)
    public void compareCopies(Copies m) throws Exception {
        for (Object member : m.repairs) m.repair.invoke(member);
    }

    @State(Scope.Benchmark)
    public static class Expired extends Cluster {
        /** The life of an entry, in seconds: long enough to write them all. */
        @Param("15")
        public int life;

        @Setup
        public void expire() throws Exception {
            var timeToLive = Duration.ofSeconds(life);
            start(timeToLive);
            write(0, 1, entries);
            long written = System.nanoTime();
            if (held() < entries) throw new IllegalStateException("Entries expired before the last write");
            Thread.sleep(timeToLive.minusNanos(System.nanoTime() - written));
        }

        long held() {
            return members.stream()
                    .mapToLong(m -> {
                        var stats = m.memberMap("data").localStats();
                        return stats.entries() + stats.backupEntries();
                    })
                    .sum();
        }
    }

    /** From the moment every entry is expired until the members hold none, neither owned nor backup. */
    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Warmup(iterations = 0)
    @Measurement(iterations = 1)
    public void purge(Expired m) throws InterruptedException {
        await(120, () -> m.held() == 0);
    }

    private static void await(int seconds, BooleanSupplier condition) throws InterruptedException {
        long start = System.nanoTime();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(seconds))
                throw new IllegalStateException("Not reached in " + seconds + " s");
            Thread.sleep(20);
        }
    }

    /** A JMH profiler: the processors the other programs of the machine keep busy during an iteration. */
    public static final class Others implements InternalProfiler {
        private long start;
        private long own;

        @Override
        public String getDescription() {
            return "Processors used by the other programs";
        }

        @Override
        public void beforeIteration(BenchmarkParams benchmark, IterationParams iteration) {
            MACHINE.getCpuLoad(); // the next call covers the time since this one
            own = MACHINE.getProcessCpuTime();
            start = System.nanoTime();
        }

        @Override
        @SuppressWarnings("rawtypes") // JMH's own signature
        public Collection<? extends Result> afterIteration(
                BenchmarkParams benchmark, IterationParams iteration, IterationResult result) {
            double mine = (double) (MACHINE.getProcessCpuTime() - own) / (System.nanoTime() - start);
            return List.of(new ScalarResult(
                    "others", Math.max(0, MACHINE.getCpuLoad() * PROCESSORS - mine), "cpus", AggregationPolicy.AVG));
        }
    }
}
