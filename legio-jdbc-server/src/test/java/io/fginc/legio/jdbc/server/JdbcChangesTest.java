package io.fginc.legio.jdbc.server;

import static io.fginc.legio.stream.api.MapChangeSource.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.stream.api.MapChangeSource;
import java.net.InetSocketAddress;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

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
}
