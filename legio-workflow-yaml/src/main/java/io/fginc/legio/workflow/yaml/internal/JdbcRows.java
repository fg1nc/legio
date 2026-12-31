package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.jdbc.JdbcSource;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/// The columns a step declares, read from a table of a [Database].
///
/// @param ranges how several tasks share the table, or null for only one
public record JdbcRows(Database database, String table, List<Column> columns, Ranges ranges)
        implements DataSource<Row, JdbcSource.Range> {
    public JdbcRows {
        columns = List.copyOf(columns);
    }

    /// Cuts the values of a column of integers from `from` to `to` in equal parts. The first and the last also take
    /// what is outside, so that no row is missed.
    public record Ranges(String column, long from, long to, int parts) implements Serializable {}

    private JdbcSource source() {
        var source = JdbcSource.table(database, table)
                .columns(columns.stream().map(Column::name).toArray(String[]::new));
        return ranges == null
                ? source
                : source.partitionedBy(ranges.column(), ranges.from(), ranges.to(), ranges.parts());
    }

    @Override
    public Set<Capability> requirements() {
        return source().requirements();
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    @Override
    public List<JdbcSource.Range> splits() {
        return source().splits();
    }

    @Override
    public Iterator<Row> read(JdbcSource.Range range, Filter filter, TaskContext task) throws IOException {
        try {
            return new Rows(source().read(range, null, task));
        } catch (SQLException failure) {
            // Without its cause, whose message can hold an address.
            throw new IOException(database.explain(failure));
        }
    }

    @Override
    public String describe() {
        return "table '" + table + "' of the database '" + database.name() + "'";
    }

    private final class Rows implements Iterator<Row>, AutoCloseable {
        private final Iterator<Row> rows;
        private final List<String> names = columns.stream().map(Column::name).toList();

        Rows(Iterator<Row> rows) {
            this.rows = rows;
        }

        @Override
        public boolean hasNext() {
            try {
                return rows.hasNext();
            } catch (RuntimeException failure) {
                throw new IllegalStateException(database.explain(failure));
            }
        }

        @Override
        public Row next() {
            var row = rows.next();
            var values = new Object[columns.size()];
            for (int i = 0; i < values.length; i++) values[i] = value(row.get(i), columns.get(i));
            return Row.of(names, values);
        }

        private Object value(Object value, Column column) {
            Object converted = value == null ? null : JdbcRows.value(value, column.type());
            if (converted != null || value == null) return converted;
            throw new IllegalArgumentException("table '" + table + "', column '" + column.name() + "' holds a "
                    + value.getClass().getSimpleName() + ", not a " + column.type());
        }

        @Override
        public void close() throws IOException {
            try {
                if (rows instanceof AutoCloseable open) open.close();
            } catch (Exception failure) {
                throw new IOException(database.explain(failure));
            }
        }
    }

    /// {@return the same value in the type of the column, or null if it would lose something}
    private static Object value(Object value, Type type) {
        return switch (type) {
            case STRING -> value instanceof String ? value : value instanceof UUID ? value.toString() : null;
            case BOOLEAN -> value instanceof Boolean ? value : null;
            case DATE -> value instanceof LocalDate ? value : null;
            case DOUBLE -> value instanceof Double || value instanceof Float ? ((Number) value).doubleValue() : null;
            case DECIMAL -> decimal(value);
            case LONG -> {
                var number = decimal(value);
                try {
                    yield number == null ? null : (Object) number.longValueExact();
                } catch (ArithmeticException notALong) {
                    yield null;
                }
            }
        };
    }

    private static BigDecimal decimal(Object value) {
        return switch (value) {
            case BigDecimal number -> number;
            case BigInteger number -> new BigDecimal(number);
            case Long number -> BigDecimal.valueOf(number);
            case Integer number -> BigDecimal.valueOf(number);
            case Short number -> BigDecimal.valueOf(number);
            case Byte number -> BigDecimal.valueOf(number);
            default -> null;
        };
    }
}
