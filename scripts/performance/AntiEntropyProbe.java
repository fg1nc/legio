package io.fginc.legio;

import io.fginc.legio.api.Consistency;
import com.sun.management.OperatingSystemMXBean;
import com.sun.management.ThreadMXBean;
import io.fginc.legio.internal.node.Node;
import io.fginc.legio.internal.partition.AntiEntropy;
import java.lang.management.ManagementFactory;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Executors;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

/** Compare the same sequence of requests with and without explicit rounds of real TCP repair. */
public final class AntiEntropyProbe {
    private static final int KEYS = 20_000;
    private static final int ROUNDS = 30;
    private static final int READS = 100;
    private static final int PERIOD_MS = 250;
    private static final OperatingSystemMXBean CPU = ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
    private static final ThreadMXBean MEMORY = ManagementFactory.getPlatformMXBean(ThreadMXBean.class);
    private final List<LegioNode> nodes = new ArrayList<>();
    private final List<AntiEntropy> repairs = new ArrayList<>();
    private LegioMap<Integer, byte[]> map;

    private void start(Path dir) throws Exception {
        var cluster = UUID.randomUUID().toString();
        // Keep the production API unchanged. No timer can race an explicit round.
        var field = Node.class.getDeclaredField("antiEntropy");
        field.setAccessible(true);
        for (int i = 0; i < 3; i++) {
            int port;
            try (var socket = new ServerSocket(0)) {
                port = socket.getLocalPort();
            }
            var b = LegioConfig.builder()
                    .clusterName(cluster)
                    .multicast(false)
                    .persistIdentity(false)
                    .banner(false)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .port(port)
                    .nodeId("probe-" + i)
                    .dataDir(dir.resolve("n" + i))
                    .partitionCount(31)
                    .backupCount(1)
                    .antiEntropyInterval(Duration.ZERO);
            if (i > 0) b.seeds("127.0.0.1:" + nodes.getFirst().localMember().port());
            var node = LegioNode.start(b.build());
            nodes.add(node);
            repairs.add((AntiEntropy) field.get(node.node()));
        }
        long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
        while (nodes.stream().anyMatch(n -> !n.isReady() || n.members().size() != 3)
                || nodes.getFirst().clusterInfo().get().redundancy() != Redundancy.SAFE) {
            if (System.nanoTime() > deadline) throw new IllegalStateException("Cluster not ready");
            Thread.sleep(100);
        }
        map = nodes.getFirst().memberMap("profile");
        var random = new Random(629);
        var batch = new HashMap<Integer, byte[]>();
        for (int key = 0; key < KEYS; key++) {
            byte[] value = new byte[1024];
            random.nextBytes(value);
            batch.put(key, value);
            if (batch.size() == 100) {
                map.withConsistency(Consistency.ALL).putAll(batch);
                batch.clear();
            }
        }
    }

    private static void waitUntil(long time) throws InterruptedException {
        long left = time - System.nanoTime();
        if (left > 0) Thread.sleep(Duration.ofNanos(left));
    }

    private void window(Path dir, String name, boolean writes, boolean repair) throws Exception {
        long[] latency = new long[READS * ROUNDS];
        var random = new Random(383);
        Path path = dir.resolve(name + ".jfr");
        try (var recording = new Recording();
                var worker = Executors.newSingleThreadExecutor()) {
            recording
                    .enable("jdk.ExecutionSample")
                    .withPeriod(Duration.ofMillis(5))
                    .withStackTrace();
            recording.enable("jdk.ObjectAllocationSample").withStackTrace();
            recording.start();
            long cpu = CPU.getProcessCpuTime();
            long bytes = MEMORY.getTotalThreadAllocatedBytes();
            long start = System.nanoTime();
            var job = worker.submit(() -> {
                for (int r = 0; r < ROUNDS; r++) {
                    waitUntil(start + r * PERIOD_MS * 1_000_000L);
                    if (repair) repairs.forEach(AntiEntropy::repair);
                }
                return null;
            });
            for (int i = 0; i < latency.length; i++) {
                waitUntil(start + i * PERIOD_MS * 1_000_000L / READS);
                int key = random.nextInt(KEYS);
                long t = System.nanoTime();
                byte[] v = map.get(key);
                latency[i] = System.nanoTime() - t;
                if (v == null || v.length != 1024) throw new AssertionError("Missing key " + key);
                if (writes && i % 4 == 0) {
                    var updated = v.clone();
                    updated[0]++;
                    map.set(key, updated);
                }
            }
            job.get();
            waitUntil(start + ROUNDS * PERIOD_MS * 1_000_000L);
            double seconds = (System.nanoTime() - start) / 1e9;
            bytes = MEMORY.getTotalThreadAllocatedBytes() - bytes;
            cpu = CPU.getProcessCpuTime() - cpu;
            recording.stop();
            recording.dump(path);
            Arrays.sort(latency);
            System.out.printf(
                    Locale.ROOT,
                    "%s,%.3f,%.2f,%.2f,%.3f",
                    name,
                    seconds,
                    cpu / 1e7 / seconds,
                    bytes / 1048576.0 / seconds,
                    latency[latency.length * 99 / 100 - 1] / 1e6);
        }
        long cpuSamples = 0, repairSamples = 0, allocations = 0, repairAllocations = 0;
        try (var file = new RecordingFile(path)) {
            while (file.hasMoreEvents()) {
                var event = file.readEvent();
                if (event.getStackTrace() == null) continue;
                boolean related = event.getStackTrace().getFrames().stream().anyMatch(f -> {
                    var type = f.getMethod().getType().getName();
                    return type.startsWith("io.fginc.legio.internal.partition.AntiEntropy")
                            || type.startsWith("io.fginc.legio.internal.partition.TrackedStore");
                });
                switch (event.getEventType().getName()) {
                    case "jdk.ExecutionSample" -> {
                        cpuSamples++;
                        if (related) repairSamples++;
                    }
                    case "jdk.ObjectAllocationSample" -> {
                        allocations++;
                        if (related) repairAllocations++;
                    }
                }
            }
        }
        System.out.printf(",%d,%d,%d,%d%n", cpuSamples, repairSamples, allocations, repairAllocations);
        var info = nodes.getFirst().clusterInfo().get();
        if (!info.complete()
                || info.redundancy() != Redundancy.SAFE
                || nodes.stream().anyMatch(n -> n.members().size() != 3))
            throw new IllegalStateException("Cluster changed during " + name);
    }

    public static void main(String[] args) throws Exception {
        var dir = Files.createDirectory(Path.of(args[0]));
        var probe = new AntiEntropyProbe();
        try {
            probe.start(dir);
            System.out.println(
                    "window,seconds,cpu_percent,MiB_per_s,get_p99_ms,cpu_samples,related_cpu,alloc_samples,related_alloc");
            probe.window(dir, "warmup", true, true);
            for (boolean writes : List.of(false, true)) {
                String mode = writes ? "writes" : "idle";
                probe.window(dir, mode + "-off-1", writes, false);
                probe.window(dir, mode + "-on-1", writes, true);
                probe.window(dir, mode + "-on-2", writes, true);
                probe.window(dir, mode + "-off-2", writes, false);
            }
        } finally {
            for (var n : probe.nodes.reversed()) n.close();
        }
    }
}
