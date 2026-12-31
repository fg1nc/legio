package io.fginc.legio.jdbc.server;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Local two-member sample for JDBC tools. */
public final class JdbcDemo {
    private JdbcDemo() {}

    static LegioNode member(String cluster, int port, String... seeds) {
        var config = LegioConfig.builder()
                .clusterName(cluster)
                .service(Datasets.SERVICE)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .persistIdentity(false)
                .banner(false)
                .multicast(false);
        if (seeds.length > 0) config.seeds(seeds);
        return LegioNode.start(config.build());
    }

    static void populate(LegioNode a, LegioNode b) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        while (!(a.isReady()
                && b.isReady()
                && a.members().size() == 2
                && b.members().size() == 2
                && a.serviceDirectory().targets(Datasets.SERVICE).size() == 2)) {
            if (System.nanoTime() > deadline) throw new IllegalStateException("Cluster startup timeout");
            Thread.sleep(100);
        }
        var orders = b.<Integer, Row>memberMap("orders");
        String[] cities = {"Lyon", "Paris", "Nantes", "Lyon", "Paris", "Lyon"};
        long[] amounts = {120, 90, 65, 80, 110, 45};
        for (int i = 0; i < cities.length; i++) {
            orders.put(i + 1, new Row(List.of("id", "city", "amount"), List.of(i + 1, cities[i], amounts[i])));
        }
        var samples = b.<Integer, Row>memberMap("samples");
        for (int i = 1; i <= 300; i++) {
            samples.put(i, new Row(List.of("id", "label"), Arrays.asList(i, i == 1 ? null : "test-" + i)));
        }
        var id = new SqlColumn("id", SqlType.INTEGER);

        var maps = SqlMaps.of(b);
        maps.declare(
                "orders",
                SqlSchema.of(id, new SqlColumn("city", SqlType.VARCHAR), new SqlColumn("amount", SqlType.BIGINT)));
        maps.declare("samples", SqlSchema.of(id, new SqlColumn("label", SqlType.VARCHAR)));
    }

    public static void main(String[] args) throws Exception {
        String cluster = "jdbc-read-" + UUID.randomUUID();
        try (var a = member(cluster, 18761);
                var b = member(cluster, 18762, "127.0.0.1:18761")) {
            populate(a, b);
            try (var server = JdbcServer.on(a).localTables("orders", "samples").start()) {
                System.out.println(
                        "Ready jdbc:legio://127.0.0.1:" + server.address().getPort());
                new CountDownLatch(1).await();
            }
        }
    }
}
