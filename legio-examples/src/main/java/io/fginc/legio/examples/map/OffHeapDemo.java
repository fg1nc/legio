package io.fginc.legio.examples.map;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.UnaryOperator;

/**
 * Maps kept outside the Java heap: their entries live in native memory (module {@code legio-offheap}),
 * which the garbage collector neither scans nor copies. Each member bounds that
 * memory; past 7/8 of the bound a map with a maximum size evicts, a map without one refuses writes.
 *
 * <p>What you should see: 20,000 sessions written, the native memory they take on each member and
 * how little the heap and the collector saw of them; then 40,000 more, beyond the bound, kept under
 * it by evictions; last, a map without maximum size refusing a write with a message that says why.
 *
 * <p>Run it: {@code ./gradlew :legio-examples:run -Pdemo=offheap}.
 */
public final class OffHeapDemo {

    /** Native memory of the off-heap maps on each member. */
    private static final long LIMIT = 16L << 20;

    private static final int VALUE_BYTES = 200;
    private static final int THREADS = 8;

    private OffHeapDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("offheap");
    }

    public static void run(DemoOutput out) throws Exception {
        // The same settings on every member: "sessions" in native memory with a maximum size (it
        // evicts at the bound), every map named "ledger-*" in native memory too, without one (it
        // refuses writes at the bound). LEGIO_OFFHEAP_MAPS and LEGIO_OFFHEAP_MAX_BYTES do the same
        // for legio-server.
        UnaryOperator<LegioConfig.Builder> offHeap = config -> config.map(
                        "sessions",
                        MapConfig.builder()
                                .storage(MapConfig.Storage.OFF_HEAP)
                                .maxSize(10_000_000)
                                .build())
                .offHeapMaps("ledger-*")
                .offHeapMaxBytes(LIMIT);
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0, offHeap);
            LegioNode node2 = cluster.start(1, offHeap);
            cluster.awaitMembers(2, node1, node2);
            LegioMap<String, byte[]> sessions = node1.memberMap("sessions");

            out.step(String.format(
                    Locale.ROOT, "write 20,000 sessions of %d bytes, from %d threads", VALUE_BYTES, THREADS));
            long heapBefore = heapUsed();
            long gcBefore = gcMillis();
            long start = System.nanoTime();
            write(sessions, 0, 20_000);
            out.printf("written in %d ms", (System.nanoTime() - start) / 1_000_000);
            for (LegioNode node : List.of(node1, node2)) {
                MemberInfo.OffHeap memory = offHeap(node);
                out.printf(
                        "  %s: %s used in native memory, %s held, limit %s",
                        node.localMember().port(),
                        mib(memory.usedBytes()),
                        mib(memory.reservedBytes()),
                        mib(memory.maxBytes()));
            }
            long nativeUsed = offHeap(node1).usedBytes() + offHeap(node2).usedBytes();
            out.printf(
                    "  heap in use after a collection: %+d MiB since the start, for %s of entries; collector time %d ms",
                    (heapUsed() - heapBefore) >> 20, mib(nativeUsed), gcMillis() - gcBefore);
            Expect.that(sessions.size() == 20_000, "every session is kept under the limit");
            Expect.that(nativeUsed > 20_000L * VALUE_BYTES * 2, "both copies of every session are in native memory");

            out.step("write 40,000 more: beyond the limit, the map evicts to stay under it");
            write(sessions, 20_000, 60_000);
            int kept = sessions.size();
            long evicted = sessions.stats().evictions();
            out.printf("%,d sessions kept of 60,000 written, %,d evicted", kept, evicted);
            for (LegioNode node : List.of(node1, node2)) {
                MemberInfo.OffHeap memory = offHeap(node);
                out.printf(
                        "  %s: %s held, limit %s", node.localMember().port(), mib(memory.reservedBytes()), mib(LIMIT));
                // Compaction may go beyond the limit by a block while it moves entries.
                Expect.that(memory.reservedBytes() <= LIMIT + (1L << 20), "native memory stays under the limit");
            }
            Expect.that(kept < 60_000 && evicted > 0, "the map evicted to make room");
            Expect.that(sessions.containsKey("session-59999"), "the latest session is there");

            out.step("a map without maximum size refuses the write it cannot keep");
            LegioMap<Integer, byte[]> ledger = node2.memberMap("ledger-2026");
            String refusal = null;
            for (int i = 0; refusal == null && i < 1_000_000; i++) {
                try {
                    ledger.put(i, new byte[4096]);
                } catch (LegioException e) {
                    refusal = e.getMessage();
                }
            }
            out.println("  refused: " + refusal);
            Expect.that(refusal != null && refusal.contains("maxSize"), "the refusal says how to make room");
        }
    }

    /** Puts sessions {@code from} to {@code to} (excluded), split over {@link #THREADS} threads. */
    private static void write(LegioMap<String, byte[]> sessions, int from, int to) throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(THREADS)) {
            List<Future<?>> parts = new ArrayList<>();
            for (int t = 0; t < THREADS; t++) {
                int first = from + t;
                parts.add(pool.submit(() -> {
                    byte[] value = new byte[VALUE_BYTES];
                    for (int i = first; i < to; i += THREADS) {
                        sessions.put("session-" + i, value);
                    }
                }));
            }
            for (Future<?> part : parts) {
                part.get();
            }
        }
    }

    private static MemberInfo.OffHeap offHeap(LegioNode node) {
        return node.info().members().stream()
                .filter(MemberInfo::local)
                .findFirst()
                .orElseThrow()
                .storage()
                .orElseThrow()
                .offHeap();
    }

    /** Heap in use right after a collection. */
    private static long heapUsed() {
        System.gc();
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }

    /** Time the collectors of this JVM spent so far. */
    private static long gcMillis() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionTime)
                .sum();
    }

    private static String mib(long bytes) {
        return bytes == Long.MAX_VALUE ? "none" : String.format(Locale.ROOT, "%.1f MiB", bytes / 1048576.0);
    }
}
