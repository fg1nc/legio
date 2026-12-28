package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Row;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/** The same rows in an in-memory DuckDB, whose answers are the expected ones. */
final class Reference implements AutoCloseable {

    private final Connection connection;

    Reference() throws SQLException {
        this.connection = DriverManager.getConnection("jdbc:duckdb:");
    }

    void execute(String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    void table(String name, SqlSchema schema, List<Row> rows) throws SQLException {
        execute("CREATE TABLE " + name + " ("
                + schema.columns().stream().map(c -> c.name() + " " + c.type()).collect(Collectors.joining(", "))
                + ")");
        String marks = schema.columns().stream().map(c -> "?").collect(Collectors.joining(", "));
        try (PreparedStatement insert =
                connection.prepareStatement("INSERT INTO " + name + " VALUES (" + marks + ")")) {
            for (Row row : rows) {
                for (int i = 0; i < row.size(); i++) {
                    insert.setObject(i + 1, row.get(i));
                }
                insert.executeUpdate();
            }
        }
    }

    List<List<Object>> query(String sql) throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery(sql)) {
            List<List<Object>> rows = new ArrayList<>();
            int columns = result.getMetaData().getColumnCount();
            while (result.next()) {
                List<Object> row = new ArrayList<>();
                for (int i = 1; i <= columns; i++) {
                    row.add(comparable(result.getObject(i)));
                }
                rows.add(row);
            }
            return sorted(rows);
        }
    }

    /** The rows of {@code result}, once checked against its schema. */
    static List<List<Object>> values(SqlDataset result) {
        List<Row> rows = result.rows().collect();
        rows.forEach(row -> checkTypes(result.schema(), row));
        return values(rows);
    }

    private static void checkTypes(SqlSchema schema, Row row) {
        assertEquals(schema.columns().stream().map(SqlColumn::name).toList(), row.columns());
        for (int i = 0; i < row.size(); i++) {
            SqlType type = schema.columns().get(i).type();
            Object value = row.get(i);
            boolean fits = value == null
                    || switch (type.kind()) {
                        case BOOLEAN -> value instanceof Boolean;
                        case INTEGER -> value instanceof Integer;
                        case BIGINT -> value instanceof Long;
                        case DOUBLE -> value instanceof Double;
                        case DECIMAL ->
                            value instanceof BigDecimal d
                                    && d.scale() == type.scale()
                                    && d.precision() <= type.precision();
                        case VARCHAR -> value instanceof String;
                        case DATE -> value instanceof LocalDate;
                    };
            assertTrue(fits, () -> schema.columns() + " but " + row);
        }
    }

    static List<List<Object>> values(List<Row> rows) {
        return sorted(rows.stream()
                .map(r -> r.values().stream().map(Reference::comparable).collect(Collectors.toList()))
                .collect(Collectors.toList()));
    }

    /** Equal values as equal objects: decimals whatever their scale, one zero; the class still counts. */
    private static Object comparable(Object value) {
        return switch (value) {
            case BigDecimal d -> d.signum() == 0 ? BigDecimal.ZERO : d.stripTrailingZeros();
            case Double d -> d == 0 ? 0d : d;
            case java.sql.Date d -> d.toLocalDate();
            case LocalDate d -> d;
            case null, default -> value;
        };
    }

    private static List<List<Object>> sorted(List<List<Object>> rows) {
        return rows.stream()
                .sorted(java.util.Comparator.comparing(String::valueOf))
                .toList();
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }
}
