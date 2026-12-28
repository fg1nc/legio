package io.fginc.legio.dataset.jdbc;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A dataset of {@link Row}s inserted into a database table through JDBC, each partition in one
 * transaction on the member that computes it. The table must exist; each row's columns name the
 * table's columns ({@code INSERT INTO table (columns of the first row) VALUES (?, ...)}).
 *
 * <pre>{@code
 * long inserted = totals.write(JdbcSink.into(db, "daily_totals"));
 * }</pre>
 *
 * <p><b>Once per partition.</b> The transaction of a partition first inserts a marker
 * {@code (write_id, part)} into the commit table ({@code legio_commits} by default, created by
 * {@link #prepare} if missing, its key the pair), then the rows, then commits. A second attempt at
 * the same partition cannot insert the marker again: it rolls back, and the partition's rows are in
 * the table once. The database must be transactional, and the markers stay in the commit table
 * (delete them once no write of theirs can run any more).
 *
 * @param connector   opens the connections, on every member
 * @param table       the table to insert into, a plain (optionally qualified) name
 * @param commitTable the table of commit markers, a plain name
 * @param batchSize   rows per JDBC batch
 */
public record JdbcSink(JdbcConnector connector, String table, String commitTable, int batchSize)
        implements DataSink<Row> {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcSink.class);

    /// Configures the destination and commit tables and validates the positive batch size.
    ///
    /// @param connector opens the connections, on every member
    /// @param table the table to insert into, a plain (optionally qualified) name
    /// @param commitTable the table of commit markers, a plain name
    /// @param batchSize rows per JDBC batch
    public JdbcSink {
        Objects.requireNonNull(connector, "connector");
        Sql.name(table);
        Sql.name(commitTable);
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize " + batchSize);
        }
    }

    /// Rows inserted into `table`, markers in `legio_commits`, 1000 rows per batch.
    ///
    /// @param connector factory opening database connections on executing members
    /// @param table database table name
    /// @return a sink targeting the named table
    public static JdbcSink into(JdbcConnector connector, String table) {
        return new JdbcSink(connector, table, "legio_commits", 1000);
    }

    /// The same sink, its commit markers in `table`.
    ///
    /// @param table table used to record committed partition writes
    /// @return a sink with the selected commit marker table
    public JdbcSink commitTable(String table) {
        return new JdbcSink(connector, this.table, table, batchSize);
    }

    /// The same sink, `rows` rows per batch.
    ///
    /// @param rows positive number of rows per JDBC batch
    /// @return a sink using the requested batch size
    public JdbcSink batchSize(int rows) {
        return new JdbcSink(connector, table, commitTable, rows);
    }

    @Override
    public Set<Capability> requirements() {
        return Set.of(JdbcCapability.CAPABILITY);
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    @Override
    public void prepare(String writeId, int partitions) throws SQLException {
        try (Connection connection = connector.connect();
                Statement statement = connection.createStatement()) {
            try {
                statement
                        .executeQuery("SELECT COUNT(*) FROM " + commitTable + " WHERE 1 = 0")
                        .close();
            } catch (SQLException missing) {
                statement.executeUpdate("CREATE TABLE " + commitTable
                        + " (write_id VARCHAR(128) NOT NULL, part INT NOT NULL, row_count BIGINT NOT NULL,"
                        + " PRIMARY KEY (write_id, part))");
                LOG.info("Created the commit table {}", commitTable);
            }
            if (!connection.getAutoCommit()) {
                connection.commit();
            }
        }
    }

    @Override
    public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task)
            throws SQLException {
        try (Connection connection = connector.connect()) {
            connection.setAutoCommit(false);
            try {
                if (!mark(connection, writeId, partition)) {
                    connection.rollback();
                    LOG.debug("Partition {} of write {} was committed by another attempt", partition, writeId);
                    return;
                }
                long count = insert(connection, rows);
                try (PreparedStatement done = connection.prepareStatement(
                        "UPDATE " + commitTable + " SET row_count = ? WHERE write_id = ? AND part = ?")) {
                    done.setLong(1, count);
                    done.setString(2, writeId);
                    done.setInt(3, partition);
                    done.executeUpdate();
                }
                connection.commit();
                LOG.debug("Inserted {} rows of partition {} on {}", count, partition, task.member());
            } catch (SQLException | RuntimeException e) {
                connection.rollback();
                throw e;
            }
        }
    }

    /** Inserts the marker of the partition; {@code false} when another attempt holds it. */
    private boolean mark(Connection connection, String writeId, int partition) throws SQLException {
        try (PreparedStatement marker = connection.prepareStatement(
                "INSERT INTO " + commitTable + " (write_id, part, row_count) VALUES (?, ?, 0)")) {
            marker.setString(1, writeId);
            marker.setInt(2, partition);
            marker.executeUpdate();
            return true;
        } catch (SQLException e) {
            if (e.getSQLState() == null || !e.getSQLState().startsWith("23")) {
                throw e;
            }
            // Even a duplicate key may be for a different constraint. Some databases also
            // reject any statement until the failing transaction has been rolled back.
            connection.rollback();
            try (PreparedStatement check =
                    connection.prepareStatement("SELECT 1 FROM " + commitTable + " WHERE write_id = ? AND part = ?")) {
                check.setString(1, writeId);
                check.setInt(2, partition);
                try (ResultSet found = check.executeQuery()) {
                    if (found.next()) {
                        return false;
                    }
                }
            }
            throw e;
        }
    }

    private long insert(Connection connection, Iterator<? extends Row> rows) throws SQLException {
        PreparedStatement insert = null;
        List<String> columns = Collections.emptyList();
        long count = 0;
        try {
            int pending = 0;
            while (rows.hasNext()) {
                Row row = rows.next();
                if (insert == null) {
                    columns = row.columns();
                    List<String> marks = new ArrayList<>();
                    for (String column : columns) {
                        Sql.name(column);
                        marks.add("?");
                    }
                    insert = connection.prepareStatement("INSERT INTO " + table + " (" + String.join(", ", columns)
                            + ") VALUES (" + String.join(", ", marks) + ")");
                }
                for (int i = 0; i < columns.size(); i++) {
                    insert.setObject(i + 1, row.get(columns.get(i)));
                }
                insert.addBatch();
                count++;
                if (++pending == batchSize) {
                    insert.executeBatch();
                    pending = 0;
                }
            }
            if (insert != null && pending > 0) {
                insert.executeBatch();
            }
            return count;
        } finally {
            if (insert != null) {
                insert.close();
            }
        }
    }
}
