package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.TestPorts;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.net.InetSocketAddress;
import java.sql.DriverManager;
import java.sql.Types;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class PrimaryKeysTest {
    @Test
    void exposesOnlyManagedKeysInTheCurrentReadersCatalog() throws Exception {
        try (var node = JdbcDemo.member("metadata-" + UUID.randomUUID(), TestPorts.free(1)[0]);
                var server = JdbcServer.on(node)
                        .bind(new InetSocketAddress("127.0.0.1", 0))
                        .reader("writer", "pw-test-only-123456"::equals, "legacy")
                        .writableTables("writer", "Order_Items", "OrderXItems", "secret")
                        .reader("reader", "pw-test-only-123456"::equals, "legacy", "Order_Items", "OrderXItems")
                        .start()) {
            String url = "jdbc:legio://127.0.0.1:" + server.address().getPort();
            SqlMaps.of(node).declare("legacy", SqlSchema.of(new SqlColumn("id", SqlType.INTEGER)));
            try (var writer = DriverManager.getConnection(url, "writer", "pw-test-only-123456");
                    var reader = DriverManager.getConnection(url, "reader", "pw-test-only-123456");
                    var s = writer.createStatement()) {
                var meta = reader.getMetaData();
                try (var keys = meta.getPrimaryKeys(null, null, "Order_Items")) {
                    assertFalse(keys.next());
                }
                s.executeUpdate("CREATE TABLE Order_Items (label VARCHAR NOT NULL, item_id BIGINT PRIMARY KEY)");
                s.executeUpdate("CREATE TABLE OrderXItems (sku INTEGER PRIMARY KEY)");
                s.executeUpdate("CREATE TABLE secret (secret_id VARCHAR PRIMARY KEY)");
                try (var keys = meta.getPrimaryKeys(null, null, "ORDER_ITEMS")) {
                    var info = keys.getMetaData();
                    assertEquals(6, info.getColumnCount());
                    int position = 0;
                    for (String name :
                            List.of("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "KEY_SEQ", "PK_NAME")) {
                        assertEquals(name, info.getColumnLabel(++position));
                        assertEquals(position == 5 ? Types.SMALLINT : Types.VARCHAR, info.getColumnType(position));
                    }
                    assertTrue(keys.next());
                    assertNull(keys.getString("TABLE_CAT"));
                    assertNull(keys.getString("TABLE_SCHEM"));
                    assertEquals("Order_Items", keys.getString("TABLE_NAME"));
                    assertEquals("item_id", keys.getString("COLUMN_NAME"));
                    assertEquals(1, keys.getShort("KEY_SEQ"));
                    assertNull(keys.getString("PK_NAME"));
                    assertFalse(keys.next());
                }
                try (var keys = meta.getPrimaryKeys("", "", "orderxitems")) {
                    assertTrue(keys.next());
                    assertEquals("sku", keys.getString("COLUMN_NAME"));
                    assertFalse(keys.next());
                }
                for (String table : List.of("secret", "legacy", "missing", "Order%", "%", "Order_Items' OR 1=1")) {
                    try (var keys = meta.getPrimaryKeys(null, null, table)) {
                        assertFalse(keys.next(), table);
                    }
                }
                try (var keys = meta.getPrimaryKeys("other", null, "Order_Items")) {
                    assertFalse(keys.next());
                }
                try (var keys = meta.getPrimaryKeys(null, "%", "Order_Items")) {
                    assertFalse(keys.next());
                }
            }
        }
    }
}
