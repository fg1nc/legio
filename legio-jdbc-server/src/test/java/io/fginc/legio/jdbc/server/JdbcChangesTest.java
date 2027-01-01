package io.fginc.legio.jdbc.server;

import static io.fginc.legio.stream.api.MapChangeSource.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.stream.api.MapChangeSource;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(90)
class JdbcChangesTest {
    @Test
    void managedRowsFeedTheSameLogAsMapWrites() throws Exception {
        try (var a = JdbcDemo.member(UUID.randomUUID().toString(), TestPorts.free(1)[0])) {
            while (!a.isReady()) Thread.sleep(25);
            var changes = new MapChangeSource<Long, Row>("customers", 32);
            try (var server = JdbcServer.on(a)
                            .bind(new InetSocketAddress("127.0.0.1", 0))
                            .localTables()
                            .writableTables("", "customers")
                            .start();
                    var c = DriverManager.getConnection(
                            "jdbc:legio://127.0.0.1:" + server.address().getPort());
                    var s = c.createStatement()) {
                s.executeUpdate("CREATE TABLE customers (id BIGINT PRIMARY KEY, city VARCHAR(20))");
                try (var capture = changes.capture(a)) {
                    capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                    s.executeUpdate("INSERT INTO customers VALUES(1,'Lyon')");
                    s.executeUpdate("UPDATE customers SET city='Paris' WHERE id=1");
                    s.executeUpdate("DELETE FROM customers WHERE id=1");
                    int p = a.<Long, Row>memberMap("customers").partitionOf(1L);
                    var events = new ArrayList<MapChangeSource.Change<Long, Row>>();
                    while (events.size() < 5) {
                        if (changes.consume(a, "billing", p, 32, events::add) == 0) Thread.sleep(25);
                    }
                    assertEquals(
                            List.of(BEGIN, READY, UPSERT, UPSERT, DELETE),
                            events.stream().map(MapChangeSource.Change::kind).toList());
                    assertEquals("Lyon", events.get(2).value().get("city"));
                    assertEquals("Paris", events.get(3).value().get("city"));
                    assertEquals(1L, events.get(4).key());
                }
            }
        }
    }

    @Test
    void aCompleteRestartWithPersistentLogsGoesOnFromTheSavedPosition(@TempDir Path root) throws Exception {
        int port = TestPorts.free(1)[0];
        var config = LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .nodeId("one")
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + port)
                .multicast(false)
                .banner(false)
                .partitionCount(7)
                .backupCount(0)
                .persistIdentity(true)
                .dataDir(root)
                .persistentMaps(
                        "customers",
                        "__legio.cdc.images",
                        "__legio.cdc.cursors",
                        new ServiceDirectory.Capability("collections", 1).dataPrefix() + "topics")
                .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                .build();
        var changes = new MapChangeSource<Long, String>("customers", 32);
        var events = new ArrayList<MapChangeSource.Change<Long, String>>();
        int p;
        try (var a = LegioNode.start(config)) {
            while (!a.isReady()) Thread.sleep(25);
            p = a.<Long, String>memberMap("customers").partitionOf(1L);
            try (var capture = changes.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                a.<Long, String>memberMap("customers").put(1L, "Lyon");
                while (changes.progress(a, "billing", p).end() < 3) Thread.sleep(25);
                assertEquals(2, changes.consume(a, "billing", p, 2, events::add));
            }
        }
        events.clear();
        try (var a = LegioNode.start(config)) {
            while (!a.isReady()) Thread.sleep(25);
            try (var capture = changes.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                changes.consume(a, "billing", p, 32, events::add);
                assertEquals(
                        List.of(UPSERT, RESET, UPSERT, READY),
                        events.stream().map(MapChangeSource.Change::kind).toList());
                assertEquals("Lyon", events.getFirst().value());
            }
        }
    }
}
