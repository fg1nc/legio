package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JdbcTablesTest {

    private static final String SHOP = "database.shop.url=jdbc:postgresql://db/shop\n";

    @TempDir
    Path dir;

    private JdbcTables read(String content) throws Exception {
        Path file = Files.writeString(dir.resolve("databases.properties"), content);
        return JdbcTables.of(Map.of(JdbcTables.VARIABLE, file.toString()));
    }

    @Test
    void aDatabaseListsItsTablesAndViews() throws Exception {
        String url = "jdbc:h2:mem:tables-" + java.util.UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        try (var connection = java.sql.DriverManager.getConnection(url);
                var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE clients (id INT)");
            statement.execute("CREATE SCHEMA archive");
            statement.execute("CREATE TABLE archive.\"Order \"\"2026\" (id INT, \"Prix\" BIGINT)");
            statement.execute("CREATE VIEW recents AS SELECT * FROM clients");
        }
        JdbcTables databases = read("database.shop.url=" + url + "\ndatabase.other.url=jdbc:nowhere://hidden/x\n");
        List<JdbcTables.Listing> listings = databases.refresh();
        assertEquals(
                "Cannot ask database other: the console has no JDBC driver for it",
                listings.get(0).error());
        assertEquals(
                List.of("jdbc:shop.ARCHIVE.Order \"2026", "jdbc:shop.PUBLIC.CLIENTS", "jdbc:shop.PUBLIC.RECENTS"),
                listings.get(1).tables().stream()
                        .map(JdbcTables.Table::location)
                        .sorted()
                        .toList());
        var order = databases.table("jdbc:shop.ARCHIVE.Order \"2026");
        assertEquals(
                List.of("ID", "Prix"),
                JdbcTables.columns(order).stream()
                        .map(ParquetTables.Column::name)
                        .toList());
        assertEquals(null, databases.table("jdbc:shop.INFORMATION_SCHEMA.USERS"));
        try (var connection = java.sql.DriverManager.getConnection(url);
                var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE nouvelle (id INT)");
        }
        assertEquals("NOUVELLE", databases.table("jdbc:shop.PUBLIC.NOUVELLE").name());
        assertTrue(JdbcTables.of(Map.of()).refresh().isEmpty());
    }

    @Test
    void aWrongFileIsRefusedWithoutShowingItsValues() {
        for (String[] wrong : new String[][] {
            {"database.shop.url=jdbc:postgresql://db/shop?user=a&password=hidden", "database.shop.url holds credentials"
            },
            {"database.shop.url=jdbc:mysql://a:hidden@db/shop", "database.shop.url holds credentials"},
            {"database.shop.url=jdbc:oracle:thin:a/hidden@//db/shop", "database.shop.url holds credentials"},
            {SHOP + "database.shop.password=hidden", "database.shop.password is unknown"},
            {SHOP + "database.shop.user=hidden", "database.shop needs both"},
            {"database.shop.user=a\ndatabase.shop.password-variable=hidden", "database.shop.url is missing"},
            {SHOP + "table.clients=shop:hidden", "table.clients is unknown"},
        }) {
            String message = assertThrows(IllegalArgumentException.class, () -> read(wrong[0]))
                    .getMessage();
            assertTrue(message.contains(wrong[1]), message);
            assertFalse(message.contains("hidden"), message);
        }
        assertThrows(IllegalArgumentException.class, () -> JdbcTables.read(dir.resolve("absent.properties")));
    }
}
