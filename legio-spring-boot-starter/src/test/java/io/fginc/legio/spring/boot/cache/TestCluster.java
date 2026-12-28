package io.fginc.legio.spring.boot.cache;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.TestPorts;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Nodes of one test in this JVM, with a failure detected within about a second. */
final class TestCluster implements AutoCloseable {
    private final String name = "cache-" + UUID.randomUUID();
    private final List<LegioNode> nodes = new ArrayList<>();

    TestCluster(int size, Map<String, MapConfig> maps) {
        int[] ports = TestPorts.free(size);
        for (int port : ports) {
            var config = LegioConfig.builder()
                    .clusterName(name)
                    .bindAddress("127.0.0.1")
                    .port(port)
                    .portAutoIncrement(false)
                    .multicast(false)
                    .banner(false)
                    .persistIdentity(false)
                    .joinWait(Duration.ofMillis(300))
                    .probeInterval(Duration.ofMillis(200))
                    .probeTimeout(Duration.ofMillis(100))
                    .suspicionTimeout(Duration.ofSeconds(1))
                    .callTimeout(Duration.ofMillis(1500));
            for (int seed : ports) {
                config.seeds("127.0.0.1:" + seed);
            }
            maps.forEach(config::map);
            nodes.add(LegioNode.start(config.build()));
        }
        await(
                "all members",
                () -> nodes.stream().allMatch(n -> n.isReady() && n.members().size() == size));
    }

    LegioNode node(int i) {
        return nodes.get(i);
    }

    static void await(String what, java.util.function.BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("timed out waiting for " + what);
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    @Override
    public void close() {
        nodes.reversed().forEach(LegioNode::shutdown);
    }
}
