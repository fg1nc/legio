package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.DatasetService;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.serial.DefaultSerializer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The state of a dataset job stays small whatever the size of its plan and of its result, which
 * lives apart; a part of the result lost before it is read is computed again.
 */
class DatasetJobStateSizeTest {

    /** How many times each element was computed, by test run. */
    private static final Map<String, Map<String, Integer>> COMPUTED = new ConcurrentHashMap<>();

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "dataset-state-" + UUID.randomUUID();
    private LegioNode a;

    @BeforeEach
    void startCluster() {
        int[] ports = TestPorts.free(2);
        a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        await(
                "2 members",
                () -> List.of(a, b).stream()
                        .allMatch(n -> n.isReady() && n.members().size() == 2));
    }

    @AfterEach
    void stopAll() {
        COMPUTED.remove(cluster);
        started.forEach(l -> l.node().crash());
    }

    @Test
    void aResultPartLostBeforeTheSubmitterReadsItIsComputedAgain() throws Exception {
        // The first chunk written by a task other than the slow one is removed at once: when every
        // task is done, the submitter finds that part missing.
        DefaultSerializer keys = new DefaultSerializer(List.of(), Map.of(), false);
        AtomicReference<String> removed = new AtomicReference<>();
        Maps maps = a.node().maps();
        List<Thread> removers = new CopyOnWriteArrayList<>();
        Maps.Subscription subscription =
                maps.subscribe("__legio.service:dataset/results", false, false, new Maps.EventSink() {
                    @Override
                    public void event(Maps.Event event) {
                        String key = (String) keys.fromBytes(event.key());
                        if (event.type() == Maps.EventType.ADDED
                                && !key.contains("/0/")
                                && removed.compareAndSet(null, key)) {
                            removers.add(Thread.startVirtualThread(() -> maps.invoke(
                                    "__legio.service:dataset/results", event.key(), new MapOperation.Delete())));
                        }
                    }

                    @Override
                    public void lost(int partition, long count) {}
                });
        List<String> elements = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            elements.add(i + ":" + cluster);
        }
        COMPUTED.put(cluster, new ConcurrentHashMap<>());
        String run = cluster;
        List<String> back;
        try {
            back = Datasets.on(a)
                    .fromCollection(elements, 4)
                    .map(e -> counted(run, slowly(e)))
                    .collect();
        } finally {
            subscription.close();
            for (Thread t : removers) {
                t.join();
            }
        }

        assertEquals(elements, back, "every element once, in order");
        assertTrue(removed.get() != null, "a chunk was removed");
        assertTrue(Datasets.on(a).jobDiagnostics().getFirst().stages().get(0).retries() >= 1);
        Map<String, Integer> computed = COMPUTED.get(cluster);
        assertEquals(1, computed.get(elements.get(0)), computed.toString());
        assertTrue(computed.values().stream().anyMatch(n -> n == 2), "a part computed again: " + computed);
    }

    private static String counted(String run, String element) {
        COMPUTED.get(run).merge(element, 1, Integer::sum);
        return element;
    }

    @Test
    void aLargeCollectOfALargePlanWritesASmallStateAtEachRound() {
        AtomicInteger writes = new AtomicInteger();
        AtomicLong largest = new AtomicLong();
        AtomicLong written = new AtomicLong();
        Maps.Subscription subscription = a.node()
                .maps()
                .subscribe(DatasetService.JOBS, false, true, new Maps.EventSink() {
                    @Override
                    public void event(Maps.Event event) {
                        if (event.newValue() != null) {
                            writes.incrementAndGet();
                            largest.accumulateAndGet(event.newValue().length, Math::max);
                            written.addAndGet(event.newValue().length);
                        }
                    }

                    @Override
                    public void lost(int partition, long count) {}
                });
        try {
            // A plan of 1 MiB (the elements travel in it) and a result of 4 MiB, over more than one
            // lease renewal.
            List<String> elements = new ArrayList<>();
            for (int i = 0; i < 64; i++) {
                elements.add(i + ":" + "p".repeat(16 * 1024));
            }
            List<Integer> lengths = Datasets.on(a)
                    .fromCollection(elements, 8)
                    .map(DatasetJobStateSizeTest::slowly)
                    .map(e -> e + "r".repeat(48 * 1024))
                    .collect()
                    .stream()
                    .map(String::length)
                    .toList();

            assertEquals(64, lengths.size());
            assertTrue(lengths.stream().allMatch(n -> n > 64 * 1024), lengths.toString());
        } finally {
            subscription.close();
        }
        String measured = writes + " writes of the state, largest " + largest + " bytes, " + written + " in all";
        System.out.println("Job state: " + measured);
        assertTrue(writes.get() >= 3, "a few rounds and a renewal: " + measured);
        assertTrue(largest.get() < 16 * 1024, "neither the plan nor the result in the state: " + measured);
        assertTrue(written.get() < 64 * 1024, measured);
    }

    /** The first element of a slice waits, so that the coordinator renews its lease meanwhile. */
    private static String slowly(String element) {
        if (element.startsWith("0:")) {
            try {
                Thread.sleep(Duration.ofSeconds(3));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        return element;
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Timed out waiting for " + what);
    }
}
