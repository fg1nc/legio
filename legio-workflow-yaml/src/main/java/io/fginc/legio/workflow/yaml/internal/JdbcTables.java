package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.jdbc.JdbcSink;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.workflow.ExportDestination;
import java.sql.SQLException;
import java.util.Iterator;
import java.util.Set;

/// The destination of the rows that workflows add to a table of a [Database].
public final class JdbcTables implements ExportDestination {
    public static final String NAME = "jdbc";

    /// For discovery by [java.util.ServiceLoader].
    public JdbcTables() {}

    /// {@return the target of an export, as [#open] reads it}
    public static String target(Database database, String table) {
        return database.name() + ":" + table;
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public DataSink<Row> open(String target) {
        int colon = target.indexOf(':');
        if (colon < 0) throw new IllegalArgumentException("Not a target of a JdbcWriter step");
        return new Table(JdbcSink.into(new Database(target.substring(0, colon)), target.substring(colon + 1)));
    }

    /// An export starts again until the database answers. A row or a request that the database refuses would be
    /// refused each time, so that these ones end the step.
    private record Table(JdbcSink sink) implements DataSink<Row> {
        @Override
        public Set<Capability> requirements() {
            return sink.requirements();
        }

        @Override
        public Set<Capability> localRequirements() {
            return sink.localRequirements();
        }

        @Override
        public boolean repeatable() {
            return sink.repeatable();
        }

        @Override
        public void prepare(String writeId, int partitions) throws SQLException {
            try {
                sink.prepare(writeId, partitions);
            } catch (SQLException failure) {
                throw refusalOr(failure);
            }
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task)
                throws SQLException {
            try {
                sink.write(writeId, partition, rows, task);
            } catch (SQLException failure) {
                throw refusalOr(failure);
            }
        }

        private static SQLException refusalOr(SQLException failure) {
            if (Database.isRefusal(failure)) throw new IllegalStateException(failure);
            return failure;
        }
    }

    @Override
    public String describe(Throwable failure) {
        return Database.explained(failure);
    }
}
