package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.MapPage;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** Several threads page one partition while others write, expire and remove: entries that stay are read once. */
class MapPageThreadsTest {

    private static final int STAY = 6_000;

    @Test
    void entriesThatStayAreReadOnceWhileOthersComeAndGo() throws Exception {
        LegioConfig config = LegioConfig.builder()
                .clusterName("pages-" + UUID.randomUUID())
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(TestPorts.free(1)[0])
                .partitionCount(1)
                .build();
        try (LegioNode node = LegioNode.start(config);
                ExecutorService threads = Executors.newCachedThreadPool()) {
            LegioMap<String, String> map = node.memberMap("m");
            Map<String, String> all = new HashMap<>();
            for (int i = 0; i < STAY; i++) all.put("stays" + i, "v");
            map.putAll(all);
            AtomicBoolean done = new AtomicBoolean();
            List<Future<?>> writers = new ArrayList<>();
            List<Future<?>> readers = new ArrayList<>();
            for (int w = 0; w < 2; w++) {
                SplittableRandom random = new SplittableRandom(w);
                writers.add(threads.submit(() -> {
                    while (!done.get()) {
                        map.set("moves" + random.nextInt(5_000), "x");
                        map.set("dies" + random.nextInt(5_000), "x", Duration.ofMillis(5));
                        map.remove("moves" + random.nextInt(5_000));
                        map.set("stays" + random.nextInt(STAY), "changed");
                    }
                }));
            }
            for (int limit : new int[] {100, 700, 10_000}) {
                readers.add(threads.submit(() -> {
                    for (int round = 0; round < 10; round++) {
                        Set<String> read = new HashSet<>();
                        String cursor = null;
                        do {
                            MapPage<Map.Entry<String, String>> page = map.page(cursor, limit);
                            assertTrue(page.items().size() <= limit);
                            for (var entry : page.items()) {
                                assertTrue(read.add(entry.getKey()), "read twice: " + entry.getKey());
                            }
                            cursor = page.next();
                        } while (cursor != null);
                        read.removeIf(key -> !key.startsWith("stays"));
                        assertEquals(all.keySet(), read);
                    }
                }));
            }
            try {
                for (Future<?> reader : readers) reader.get();
            } finally {
                done.set(true);
            }
            for (Future<?> writer : writers) writer.get();
        }
    }
}
