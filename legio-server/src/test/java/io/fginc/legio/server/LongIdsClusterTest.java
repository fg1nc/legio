package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Codec;
import io.fginc.legio.ids.LongIds;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.spi.Clock;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
class LongIdsClusterTest {
    private static final String OPERATOR = "operator-numeric-id-test";
    private final String cluster = UUID.randomUUID().toString();
    private final int[] ports = TestPorts.free(3);
    private final Skew clock = new Skew();

    @TempDir
    Path disk;

    @Test
    void membersAndNuntiusNeverReuseIdsAcrossClockRollbackAndFullRestart() throws Exception {
        long reserved;
        try (var a = start(0);
                var b = start(1);
                var c = start(2)) {
            awaitVoters(a, b, c);
            var security = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", OPERATOR));
            try (var api = HttpApi.local(c, security, false);
                    var client = Nuntius.connect("http://127.0.0.1:" + api.port(), OPERATOR)) {
                var local = LongIds.on(a);
                var other = LongIds.on(b);
                var remote = LongIds.on(client);
                var issued = ConcurrentHashMap.<Long>newKeySet();
                assertEquals(1, local.nextLong());
                issued.add(1L);
                clock.offset = -30_000;
                // Two competing callers per generator, each consuming more than a full block.
                var together = new CyclicBarrier(6);
                try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                    List<Future<Void>> calls = new ArrayList<>();
                    for (var generator : List.of(local, other, remote, local, other, remote)) {
                        calls.add(executor.submit(() -> {
                            together.await(10, TimeUnit.SECONDS);
                            long last = 0;
                            for (int i = 0; i < 5000; i++) {
                                long id = generator.nextLong();
                                assertTrue(id > last);
                                assertTrue(issued.add(id), () -> "Duplicate " + id);
                                last = id;
                            }
                            return null;
                        }));
                    }
                    for (var call : calls) call.get(30, TimeUnit.SECONDS);
                }
                assertEquals(30_001, issued.size());
                reserved = b.atomicReference("legio.long-ids.v1", Codec.LONG).get();
                assertTrue(reserved > Collections.max(issued));
            }
        }
        // Every live generator lost its remaining values. Even those gaps must stay unused.
        try (var a = start(0);
                var b = start(1);
                var c = start(2)) {
            awaitVoters(a, b, c);
            assertEquals(reserved + 1, LongIds.on(c).nextLong());
        }
    }

    private LegioNode start(int index) {
        var config = LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .seeds("127.0.0.1:" + ports[0], "127.0.0.1:" + ports[1])
                .nodeId("ids-" + index)
                .cpVoters("ids-0", "ids-1", "ids-2")
                .persistentMaps("orders")
                .persistenceDir(disk.resolve("voter-" + index))
                .partitionCount(7)
                .operationTimeout(Duration.ofSeconds(10));
        if (index == 0) config.clock(clock);
        return LegioNode.start(config.build());
    }

    private static void awaitVoters(LegioNode... voters) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < end) {
            if (List.of(voters).stream()
                    .allMatch(n -> n.isReady()
                            && n.members().size() == 3
                            && n.cp().groups().stream()
                                    .anyMatch(g -> g.name().equals("cp-structures") && g.leader() != null))) return;
            Thread.sleep(25);
        }
        fail("No CP leader for numeric IDs");
    }

    private static final class Skew implements Clock {
        private volatile long offset = 30_000;

        @Override
        public long millis() {
            return System.currentTimeMillis() + offset;
        }

        @Override
        public long nanos() {
            return System.nanoTime();
        }
    }
}
