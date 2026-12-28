package io.fginc.legio;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;

import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.PartitionStore;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Three to four real TCP members in one JVM. Run separately for heap and disk. */
public final class RebalanceProbe {
    private static final int PARTITIONS = 97;
    private static final int BYTES = 100_000;
    private static final String MAP = "rebalance";
    private final String cluster = UUID.randomUUID().toString();
    private final List<LegioNode> nodes = new ArrayList<>();
    private final List<PartitionStore> stores = new ArrayList<>();
    private final List<List<Integer>> keys = new ArrayList<>();
    private final ConcurrentLinkedQueue<Sample> samples = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Path dir;
    private final boolean disk;

    /** Optional workload for the release qualification. Keep the original standalone probe independent. */
    public interface Workload extends AutoCloseable {
        void server(LegioNode node) throws Exception;
        LegioNode observe(String cluster, int seed, int partitions, Path directory) throws Exception;
        void start() throws Exception;
        void finish(long start, long join, long safe, long stop) throws Exception;
        int windowSeconds();
    }

    private final Workload workload;
    private LegioNode observer;

    private RebalanceProbe(Path dir, boolean disk, Workload workload) {
        this.workload = workload;
        this.dir = dir;
        this.disk = disk;
        for (int p = 0; p < PARTITIONS; p++) keys.add(new ArrayList<>());
    }

    private void join() throws Exception {
        int i = nodes.size();
        int port;
        try (var socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        var config = LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .nodeId("probe-" + i)
                .dataDir(dir.resolve("n" + i))
                .partitionCount(PARTITIONS)
                .backupCount(1)
                .partitionStore(n -> {
                    var store = new InMemoryPartitionStore(n);
                    stores.add(store);
                    return store;
                });
        if (disk)
            config.persistentMaps(MAP)
                    .persistenceDir(dir.resolve("store-" + i))
                    .persistenceSync(LegioConfig.PersistenceSync.INTERVAL);
        if (i > 0) config.seeds("127.0.0.1:" + nodes.getFirst().localMember().port());
        nodes.add(LegioNode.start(config.build()));
        if (workload != null) workload.server(nodes.getLast());
    }

    private ClusterInfo safe() throws Exception {
        long end = System.nanoTime() + Duration.ofMinutes(5).toNanos();
        while (System.nanoTime() < end) {
            int total = nodes.size() + (observer == null ? 0 : 1);
            if ((observer == null || observer.isReady() && observer.members().size() == total)
                    && nodes.stream().allMatch(n -> n.isReady() && n.members().size() == total)) {
                var view = nodes.getFirst().clusterInfo().get(15, TimeUnit.SECONDS);
                if (view.complete()
                        && view.redundancy() == Redundancy.SAFE
                        && view.migrations().isEmpty()
                        && nodes.stream()
                                .allMatch(n -> n.info().partitions().stream()
                                        .allMatch(p -> p.replicas()
                                                .equals(view.partitions()
                                                        .get(p.id())
                                                        .replicas())))) return view;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("Timeout waiting for SAFE");
    }

    private static byte[] value(int key) {
        var bytes = new byte[BYTES];
        new SplittableRandom(key).nextBytes(bytes);
        return bytes;
    }

    private void load(int count) {
        var map = nodes.getFirst().<Integer, byte[]>memberMap(MAP).withConsistency(Consistency.ALL);
        var batch = new HashMap<Integer, byte[]>();
        for (int key = 0; key < count; key++) {
            keys.get(map.partitionOf(key)).add(key);
            batch.put(key, value(key));
            if (batch.size() == 32 || key == count - 1) {
                map.putAll(batch);
                batch.clear();
            }
            if ((key + 1) % 5000 == 0) System.out.println("loaded=" + (key + 1));
        }
    }

    // Inspect the actual local copies under their locks. A distributed read could repair them.
    private void verify(ClusterInfo view, boolean content) {
        for (var part : view.partitions()) {
            int p = part.id();
            if (part.replicas().size() != 2) throw new AssertionError("Missing replica " + p);
            for (var member : part.replicas()) {
                var legio = nodes.stream()
                        .filter(n -> n.localMember().equals(member))
                        .findFirst()
                        .orElseThrow();
                var store = stores.get(nodes.indexOf(legio));
                var node = legio.node();
                var serializer = node.serializer();
                node.partitions().withLock(p, () -> {
                    int count = store.liveCount(p, MAP);
                    if (count != keys.get(p).size()) throw new AssertionError(member + " p=" + p + " entries=" + count);
                    if (!content) return;
                    for (int k : keys.get(p)) {
                        var v = store.get(p, MAP, StoredKeys.encode(serializer, k));
                        if (v == null || v.removed() || !Arrays.equals(serializer.toBytes(value(k)), v.value()))
                            throw new AssertionError(member + " p=" + p + " key=" + k);
                    }
                    System.out.printf("copy,%d,%s,%d%n", p, member.uuid(), count);
                });
            }
        }
    }

    private record Sample(int partition, long start, long end, boolean ok) {}

    private void sample(LegioMap<Integer, byte[]> map, int p) throws InterruptedException {
        int key = keys.get(p).getFirst();
        byte[] expected = value(key);
        while (running.get()) {
            long start = System.nanoTime();
            boolean ok;
            try {
                ok = Arrays.equals(expected, map.get(key));
            } catch (LegioException e) {
                ok = false;
                System.err.println("p=" + p + " " + e);
            }
            samples.add(new Sample(p, start, System.nanoTime(), ok));
            Thread.sleep(100);
        }
    }

    private void report(ClusterInfo before, ClusterInfo after, long start, long join, long safe, long stop) {
        System.out.printf(Locale.ROOT, "join_to_safe_s=%.3f%n", (safe - join) / 1e9);
        long[] times = {start, join, safe, stop};
        for (int phase = 0; phase < 3; phase++) {
            for (boolean stable : List.of(true, false)) {
                long from = times[phase], until = times[phase + 1];
                var selected = before.partitions().stream()
                        .filter(p -> p.primary()
                                        .equals(after.partitions().get(p.id()).primary())
                                == stable)
                        .map(PartitionInfo::id)
                        .toList();
                var reads = samples.stream()
                        .filter(s -> s.start >= from && s.start < until && selected.contains(s.partition))
                        .toList();
                long[] latency = reads.stream()
                        .filter(Sample::ok)
                        .mapToLong(s -> s.end - s.start)
                        .sorted()
                        .toArray();
                long maxGap = 0;
                for (int p : selected) {
                    long last = from;
                    for (var s : samples) {
                        if (s.partition == p && s.ok && s.end >= from && s.end < until) {
                            maxGap = Math.max(maxGap, s.end - last);
                            last = s.end;
                        }
                    }
                    maxGap = Math.max(maxGap, until - last);
                }
                System.out.printf(
                        Locale.ROOT,
                        "%s,%s,partitions=%d,reads=%d,failed=%d,p99_ms=%.3f,max_gap_ms=%.3f%n",
                        List.of("before", "during", "after").get(phase),
                        stable ? "stable" : "moved",
                        selected.size(),
                        reads.size(),
                        reads.size() - latency.length,
                        latency.length == 0 ? Double.NaN : latency[(int) Math.ceil(latency.length * .99) - 1] / 1e6,
                        maxGap / 1e6);
            }
        }
    }

    private void run(int count) throws Exception {
        for (int i = 0; i < 3; i++) join();
        safe();
        load(count);
        if (workload != null)
            observer = workload.observe(cluster, nodes.getFirst().localMember().port(), PARTITIONS, dir);
        var before = safe();
        if (workload != null) workload.start();
        int window = workload == null ? 5000 : 1000 * workload.windowSeconds();
        var map = nodes.getFirst().<Integer, byte[]>memberMap(MAP);
        var jobs = new ArrayList<Future<?>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                for (int p = 0; p < PARTITIONS; p++) {
                    int part = p;
                    jobs.add(pool.submit(() -> {
                        sample(map, part);
                        return null;
                    }));
                }
                Thread.sleep(2000);
                long start = System.nanoTime();
                Thread.sleep(window);
                long join = System.nanoTime();
                join();
                var after = safe();
                long safe = System.nanoTime();
                verify(after, false);
                Thread.sleep(window);
                long stop = System.nanoTime();
                running.set(false);
                for (var job : jobs) job.get();
                report(before, after, start, join, safe, stop);
                if (workload != null) workload.finish(start, join, safe, stop);
                verify(after, true);
                System.out.println("verified_bytes=" + (long) count * BYTES * 2);
            } finally {
                running.set(false);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        execute(args, null);
    }

    public static void execute(String[] args, Workload workload) throws Exception {
        if (args.length != 3 || !List.of("heap", "disk").contains(args[0]))
            throw new IllegalArgumentException("heap|disk entries new-directory");
        var probe = new RebalanceProbe(Files.createDirectory(Path.of(args[2])), args[0].equals("disk"), workload);
        try {
            probe.run(Integer.parseInt(args[1]));
        } finally {
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                try {
                    if (workload != null) workload.close();
                } finally {
                    if (probe.observer != null) pool.submit(probe.observer::close);
                    for (var node : probe.nodes) pool.submit(node::close);
                }
            }
        }
    }
}
