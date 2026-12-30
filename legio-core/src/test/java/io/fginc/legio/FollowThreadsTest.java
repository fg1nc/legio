package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.MapFollower;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Followed maps with threads that really write at the same time, which the simulator cannot show. */
class FollowThreadsTest {
    private static final int KEYS = 64;

    @Test
    void theStateOfAPartitionNeverComesBehindTheChangesMadeMeanwhile() throws Exception {
        var config = LegioConfig.builder()
                .clusterName("follow-threads")
                .port(TestPorts.free(1)[0])
                .bindAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .partitionCount(1)
                .build();
        try (var node = LegioNode.start(config)) {
            LegioMap<Integer, Integer> map = node.memberMap("counters");
            for (int key = 0; key < KEYS; key++) map.put(key, 1);
            var writing = new AtomicBoolean(true);
            List<Thread> writers = IntStream.range(0, 4)
                    .mapToObj(w -> Thread.ofPlatform().start(() -> {
                        for (int value = 2; writing.get(); value++) {
                            for (int key = w; key < KEYS; key += 4) map.put(key, value);
                        }
                    }))
                    .toList();
            var wentBack = new ConcurrentLinkedQueue<String>();
            var views = new ConcurrentLinkedQueue<Counters>();
            try {
                for (int i = 0; i < 300 && wentBack.isEmpty(); i++) {
                    var view = new Counters(wentBack);
                    views.add(view);
                    try (var _ = map.follow((key, value) -> value % 3 != 0, view)) {
                        assertTrue(view.loaded.await(20, TimeUnit.SECONDS), "the view is loaded");
                    }
                }
            } finally {
                writing.set(false);
                for (Thread writer : writers) writer.join();
            }
            assertEquals(List.of(), List.copyOf(wentBack));

            var last = new Counters(wentBack);
            try (var _ = map.follow((key, value) -> value % 3 != 0, last)) {
                assertTrue(last.loaded.await(20, TimeUnit.SECONDS), "the view is loaded");
                Map<Integer, Integer> expected = new HashMap<>(
                        map.getAll(IntStream.range(0, KEYS).boxed().collect(Collectors.toSet())));
                expected.values().removeIf(value -> value % 3 == 0);
                assertEquals(expected, last.entries);
            }
        }
    }

    /** Keeps the entries, and the values that came after a later one of the same key. */
    private static final class Counters implements MapFollower<Integer, Integer> {
        final Map<Integer, Integer> entries = new ConcurrentHashMap<>();
        final Map<Integer, Integer> highest = new ConcurrentHashMap<>();
        final ConcurrentLinkedQueue<String> wentBack;
        final CountDownLatch loaded = new CountDownLatch(1);

        Counters(ConcurrentLinkedQueue<String> wentBack) {
            this.wentBack = wentBack;
        }

        @Override
        public void onEntry(int partition, Integer key, Integer value) {
            entries.put(key, value);
            Integer before = highest.put(key, value);
            if (before != null && before > value) wentBack.add("key " + key + ": " + value + " after " + before);
        }

        @Override
        public void onRemoved(int partition, Integer key) {
            entries.remove(key);
        }

        @Override
        public void onStale(int partition) {}

        @Override
        public void onLoaded(int partition, int remaining) {
            if (remaining == 0) loaded.countDown();
        }
    }
}
