package io.fginc.legio.examples.map;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryListener;
import io.fginc.legio.EventsLost;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.ListenerRegistration;
import io.fginc.legio.MapStats;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Entry listeners: a JVM is told of every change of a map, wherever it was made, in order per key,
 * and of the events it could not get.
 *
 * <p>What you should see: the events of one key (added, updated, removed, expired) received by
 * node 1 for writes made on node 2; local listeners, one per node, that together see each change
 * once; 1,000 updates received in order while a third node leaves the cluster, with no loss
 * reported; the event counters of the map.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=listeners}.
 */
public final class EntryListenerDemo {

    private static final int UPDATES = 1_000;

    private EntryListenerDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("listeners");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            LegioNode node3 = cluster.start(2);
            cluster.awaitMembers(3, node1, node2, node3);

            out.step("a listener on node 1, writes on node 2");
            // The listener runs on a thread of node 1, one event after the other. With
            // includeValue true each event carries the old and the new value.
            LegioMap<String, Integer> stockOn1 = node1.memberMap("stock");
            LegioMap<String, Integer> stock = node2.memberMap("stock");
            List<EntryEvent<String, Integer>> received = new CopyOnWriteArrayList<>();
            EventTrace trace = new EventTrace();
            // Observe primary callbacks separately so a missing expiry can be distinguished
            // from an expiry published locally but never received on node 1.
            try (var _ = trace.observe(node1);
                    var _ = trace.observe(node2);
                    var _ = trace.observe(node3);
                    var _ = stockOn1.addEntryListener(trace.listener("received", received), true)) {
                stock.put("apples", 12);
                stock.put("apples", 9);
                stock.remove("apples");
                // An expiry is an event too, sent when the primary removes the entry.
                trace.record("put", "pears TTL 300 ms");
                stock.put("pears", 4, Duration.ofMillis(300));
                Await.until("4 changes and an expiry", () -> received.size() == 5);
            } catch (IllegalStateException failure) {
                failure.addSuppressed(new IllegalStateException(trace.toString()));
                throw failure;
            }
            for (EntryEvent<String, Integer> e : received) {
                out.printf("  %-8s %-7s %s -> %s", e.type(), e.key(), e.oldValue(), e.newValue());
            }

            out.step("local listeners: each node sees the changes of the keys it is primary for");
            // A local listener costs no network: its node calls it when it makes the change. One per
            // node covers every change once, as long as no partition moves meanwhile.
            ConcurrentHashMap<String, AtomicInteger> perNode = new ConcurrentHashMap<>();
            List<ListenerRegistration> locals = new CopyOnWriteArrayList<>();
            for (LegioNode node : List.of(node1, node2, node3)) {
                String name = node.localMember().address().toString();
                AtomicInteger count = perNode.computeIfAbsent(name, n -> new AtomicInteger());
                LegioMap<String, Integer> map = node.memberMap("stock");
                locals.add(map.addLocalEntryListener(e -> count.incrementAndGet(), false));
            }
            for (int i = 0; i < 300; i++) {
                stock.put("item-" + i, i);
            }
            Await.until("300 local events", () -> total(perNode) == 300);
            perNode.forEach((node, count) -> out.printf("  %-22s %d events", node, count.get()));
            locals.forEach(ListenerRegistration::close);

            out.step(String.format(Locale.ROOT, "%,d updates of one key while node 3 leaves the cluster", UPDATES));
            // Every event has a place in its partition's stream: the listener drops one received
            // twice, waits for one late, and reports in onLost the ones that cannot come.
            AtomicInteger last = new AtomicInteger();
            AtomicInteger outOfOrder = new AtomicInteger();
            List<EventsLost> losses = new CopyOnWriteArrayList<>();
            ListenerRegistration counter = stockOn1.addEntryListener(
                    new EntryListener<>() {
                        @Override
                        public void onEvent(EntryEvent<String, Integer> event) {
                            if (event.key().equals("visits") && event.newValue() != last.get() + 1) {
                                outOfOrder.incrementAndGet();
                            }
                            last.set(event.newValue());
                        }

                        @Override
                        public void onLost(EventsLost loss) {
                            losses.add(loss);
                        }
                    },
                    true);
            Thread writer = Thread.ofVirtual().start(() -> {
                for (int i = 1; i <= UPDATES; i++) {
                    stock.put("visits", i);
                }
            });
            node3.shutdown();
            writer.join();
            Await.until("the last update", () -> last.get() == UPDATES);
            out.printf(
                    "last value received %,d, out of order %d, losses reported %d",
                    last.get(), outOfOrder.get(), losses.size());
            Expect.that(outOfOrder.get() == 0 && losses.isEmpty(), "every update arrived, in order");
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);

            out.step("statistics: events sent by the primaries, listeners registered");
            MapStats stats = stock.stats();
            out.printf(
                    "  stock: %,d events sent to listeners, %d listener(s) still registered",
                    stats.events(), stats.listeners());
            counter.close();
        }
    }

    static final class EventTrace {
        private final long start = System.nanoTime();
        private final List<String> events = new ArrayList<>();

        ListenerRegistration observe(LegioNode node) {
            LegioMap<String, Integer> map = node.memberMap("stock");
            return map.addLocalEntryListener(
                    listener("primary " + node.localMember().address(), null), true);
        }

        EntryListener<String, Integer> listener(String source, List<EntryEvent<String, Integer>> received) {
            return new EntryListener<>() {
                @Override
                public void onEvent(EntryEvent<String, Integer> event) {
                    record(source, event);
                    if (received != null) {
                        received.add(event);
                    }
                }

                @Override
                public void onLost(EventsLost loss) {
                    record(source, loss);
                }
            };
        }

        private synchronized void record(String source, Object event) {
            events.add(Duration.ofNanos(System.nanoTime() - start) + " " + source + " " + event);
        }

        @Override
        public synchronized String toString() {
            return "Listener timeline: " + events;
        }
    }

    private static int total(ConcurrentHashMap<String, AtomicInteger> perNode) {
        return perNode.values().stream().mapToInt(AtomicInteger::get).sum();
    }
}
