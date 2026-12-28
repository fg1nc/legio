package io.fginc.legio.sql;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import java.time.Duration;
import java.util.function.BooleanSupplier;

/** Members on this host, quick to notice that another one is gone. */
final class TestCluster {

    private TestCluster() {}

    static LegioNode start(String cluster, int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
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
        return LegioNode.start(builder.build());
    }

    static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("not reached: " + what);
            }
            Thread.sleep(20);
        }
    }
}
