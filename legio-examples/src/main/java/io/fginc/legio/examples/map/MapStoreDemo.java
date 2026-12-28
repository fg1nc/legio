package io.fginc.legio.examples.map;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.UUID;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;

/**
 * Maps in front of a database: a {@link JdbcMapStore} on an in-memory H2 database backs two maps,
 * one written through, one written behind.
 *
 * <p>What you should see: a key read from the table on its first miss; a put in the table before
 * the call returns; a put the database refuses (a CHECK constraint) failing and leaving the map as
 * it was; a thousand writes on fifty keys reaching the table as fifty rows in a few batches;
 * {@code clear()} emptying the memory but not the table; {@code loadAll()} warming the map up; a
 * graceful shutdown storing the writes still queued.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=mapstore}.
 */
public final class MapStoreDemo {

    private MapStoreDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("mapstore");
    }

    public static void run(DemoOutput out) throws Exception {
        JdbcDataSource h2 = new JdbcDataSource();
        h2.setURL("jdbc:h2:mem:legio-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        sql(h2, "CREATE TABLE accounts (k VARCHAR(64) PRIMARY KEY, v INT NOT NULL CHECK (v >= 0))");
        sql(h2, "CREATE TABLE visits (k VARCHAR(64) PRIMARY KEY, v INT NOT NULL)");
        sql(h2, "INSERT INTO accounts VALUES ('alice', 100), ('bob', 50)");
        JdbcMapStore<String, Integer> accountsTable = new JdbcMapStore<>(h2, "accounts", String.class, Integer.class);
        JdbcMapStore<String, Integer> visitsTable = new JdbcMapStore<>(h2, "visits", String.class, Integer.class);

        // Every member gets the same settings and a store on the same database: the primary of a key calls it.
        UnaryOperator<LegioConfig.Builder> settings = c -> c.map(
                        "accounts",
                        MapConfig.builder()
                                .store(MapStoreConfig.builder(accountsTable).build()) // write-through
                                .build())
                .map(
                        "visits",
                        MapConfig.builder()
                                .store(MapStoreConfig.builder(visitsTable)
                                        .writeDelay(Duration.ofSeconds(1)) // write-behind
                                        .writeBatchSize(100)
                                        .build())
                                .build());

        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0, settings);
            LegioNode node2 = cluster.start(1, settings);
            cluster.awaitMembers(2, node1, node2);
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            LegioMap<String, Integer> accounts = node1.memberMap("accounts");

            out.step("Read-through: the first get of a key loads it from the table");
            out.printf("map size before any read: %d", accounts.size());
            int alice = accounts.get("alice");
            out.printf("accounts.get(alice) = %d, map size now %d", alice, accounts.size());
            Expect.that(alice == 100 && accounts.size() == 1, "alice was loaded, bob not yet");

            out.step("Write-through: the row is in the table when put returns");
            node2.<String, Integer>memberMap("accounts").put("carol", 70);
            out.printf("table after put(carol, 70): carol = %s", value(h2, "accounts", "carol"));
            Expect.that(Integer.valueOf(70).equals(value(h2, "accounts", "carol")), "carol is in the table");

            out.step("The database refuses a write (CHECK v >= 0): the put fails, the map does not change");
            try {
                accounts.put("bob", -10);
                Expect.that(false, "the put should have failed");
            } catch (LegioException e) {
                out.printf(
                        "put(bob, -10) failed: %s",
                        e.getMessage().lines().findFirst().orElse(""));
            }
            out.printf("map: bob = %d, table: bob = %s", accounts.get("bob"), value(h2, "accounts", "bob"));
            Expect.that(accounts.get("bob") == 50, "the map kept bob's value");

            out.step("Write-behind: 1,000 writes on 50 pages, coalesced per key and stored in batches");
            LegioMap<String, Integer> visits = node2.memberMap("visits");
            for (int i = 0; i < 1000; i++) {
                visits.set("page-" + (i % 50), i / 50 + 1);
            }
            out.printf("rows in visits right after the writes: %d", count(h2, "visits"));
            Await.until("visits stored", () -> count(h2, "visits") == 50 && sum(h2, "visits") == 50 * 20);
            out.printf(
                    "rows after the delay: %d, each with its last count (20); storeAll calls: %d",
                    count(h2, "visits"), visitsTable.batches());
            Expect.that(visitsTable.batches() < 50, "far fewer calls than writes");

            out.step("clear() empties the memory only; loadAll() warms the map up from the table");
            accounts.clear();
            out.printf("map size %d, table rows %d", accounts.size(), count(h2, "accounts"));
            Expect.that(accounts.isEmpty() && count(h2, "accounts") == 3, "the table kept its rows");
            long listed = accounts.loadAll();
            out.printf("loadAll() listed %d keys; map size %d, bob = %d", listed, accounts.size(), accounts.get("bob"));
            Expect.that(accounts.size() == 3, "every row is in the map again");

            out.step("A graceful shutdown stores the writes still queued");
            for (int i = 0; i < 10; i++) {
                visits.set("late-" + i, i);
            }
            out.printf("late rows before the shutdown: %d", countLike(h2, "late-%"));
            node2.shutdown();
            node1.shutdown();
            out.printf("late rows after the shutdown: %d", countLike(h2, "late-%"));
            Expect.that(countLike(h2, "late-%") == 10, "no queued write lost");
        }
    }

    private static void sql(DataSource db, String statement) throws SQLException {
        try (Connection c = db.getConnection();
                Statement s = c.createStatement()) {
            s.execute(statement);
        }
    }

    private static Integer value(DataSource db, String table, String key) {
        return query(db, "SELECT v FROM " + table + " WHERE k = '" + key + "'");
    }

    private static int count(DataSource db, String table) {
        return query(db, "SELECT COUNT(*) FROM " + table);
    }

    private static int sum(DataSource db, String table) {
        Integer sum = query(db, "SELECT SUM(v) FROM " + table);
        return sum == null ? 0 : sum;
    }

    private static int countLike(DataSource db, String pattern) {
        return query(db, "SELECT COUNT(*) FROM visits WHERE k LIKE '" + pattern + "'");
    }

    private static Integer query(DataSource db, String select) {
        try (Connection c = db.getConnection();
                PreparedStatement s = c.prepareStatement(select);
                ResultSet r = s.executeQuery()) {
            return r.next() ? r.getObject(1, Integer.class) : null;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
