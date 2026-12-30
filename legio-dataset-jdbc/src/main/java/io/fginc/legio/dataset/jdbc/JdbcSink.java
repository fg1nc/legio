package io.fginc.legio.dataset.jdbc;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.zip.CRC32;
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
 * <p><b>Once per export.</b> The sink is {@linkplain #repeatable() repeatable}: an export
 * {@linkplain io.fginc.legio.dataset.api.Dataset#write(String, DataSink) run again with its id} inserts the
 * partitions that have no marker, and none once it is finished, even when the database committed and the
 * answer was lost. Readers see the rows partition by partition: the table is complete when the write
 * returns. {@link #prepare} adds one more row per export to the commit table, {@code part} negative and
 * {@code row_count} 0, derived from the table's name and the number of partitions: the same id with
 * another of these is refused. Other rows are not detected. An id is unique per commit table.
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

    /// {@return `true`: a write run again with its id inserts the partitions that have no marker}
    @Override
    public boolean repeatable() {
        return true;
    }

    @Override
    public void prepare(String writeId, int partitions) throws SQLException {
        try (Connection connection = connector.connect();
                Statement statement = connection.createStatement()) {
            createCommitTable(connection, statement);
            boolean autoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            announce(connection, writeId, partitions);
            connection.setAutoCommit(autoCommit);
        }
    }

    private void createCommitTable(Connection connection, Statement statement) throws SQLException {
        if (hasCommitTable(connection, statement)) {
            return;
        }
        try {
            statement.executeUpdate("CREATE TABLE " + commitTable
                    + " (write_id VARCHAR(128) NOT NULL, part INT NOT NULL, row_count BIGINT NOT NULL,"
                    + " PRIMARY KEY (write_id, part))");
            if (!connection.getAutoCommit()) {
                connection.commit();
            }
            LOG.info("Created the commit table {}", commitTable);
        } catch (SQLException e) {
            // Another write may have created it meanwhile, or an earlier commit answer was lost.
            rollback(connection, e);
            if (!hasCommitTable(connection, statement)) {
                throw e;
            }
        }
    }

    private boolean hasCommitTable(Connection connection, Statement statement) throws SQLException {
        try {
            statement
                    .executeQuery("SELECT COUNT(*) FROM " + commitTable + " WHERE 1 = 0")
                    .close();
            return true;
        } catch (SQLException missing) {
            // Some databases reject any statement until the failed transaction is rolled back.
            rollback(connection, missing);
            return false;
        }
    }

    /**
     * Records what {@code writeId} writes, or checks that it is what an earlier run recorded.
     *
     * @throws IllegalStateException when the id is that of a write to another table, or of other partitions
     */
    private void announce(Connection connection, String writeId, int partitions) throws SQLException {
        int signature = signature(partitions);
        boolean inserted = false;
        if (announced(connection, writeId).isEmpty()) {
            try {
                insertMarker(connection, writeId, signature);
                connection.commit();
                inserted = true;
            } catch (SQLException e) {
                rollback(connection, e);
                if (!announced(connection, writeId).contains(signature)) {
                    throw e;
                }
            }
        }
        // Two callers may announce the same id for different things at the same time: at least one sees it.
        for (int known : announced(connection, writeId)) {
            if (known != signature) {
                if (inserted) {
                    try (PreparedStatement delete = connection.prepareStatement(
                            "DELETE FROM " + commitTable + " WHERE write_id = ? AND part = ?")) {
                        delete.setString(1, writeId);
                        delete.setInt(2, signature);
                        delete.executeUpdate();
                    }
                    connection.commit();
                }
                throw new IllegalStateException("Write " + writeId + " already has another table than " + table
                        + ", or another number of partitions than " + partitions + ", in " + commitTable
                        + ": an id names one export");
            }
        }
    }

    /** What the commit table says {@code writeId} writes: the {@link #signature}s, one at most once settled. */
    private Set<Integer> announced(Connection connection, String writeId) throws SQLException {
        Set<Integer> signatures = new HashSet<>();
        try (PreparedStatement query =
                connection.prepareStatement("SELECT part FROM " + commitTable + " WHERE write_id = ? AND part < 0")) {
            query.setString(1, writeId);
            try (ResultSet found = query.executeQuery()) {
                while (found.next()) {
                    signatures.add(found.getInt(1));
                }
            }
        }
        connection.commit(); // a new snapshot for the next look
        return signatures;
    }

    /** A negative number for this table and number of partitions, never the number of a partition. */
    private int signature(int partitions) {
        CRC32 crc = new CRC32();
        crc.update((partitions + " " + table.toLowerCase(Locale.ROOT)).getBytes(StandardCharsets.UTF_8));
        return (int) crc.getValue() | Integer.MIN_VALUE;
    }

    /** Rolls back after {@code failure}, which stays the error to report when the connection is lost too. */
    private static void rollback(Connection connection, Throwable failure) {
        try {
            if (!connection.getAutoCommit()) {
                connection.rollback();
            }
        } catch (SQLException e) {
            failure.addSuppressed(e);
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
            } catch (Throwable e) {
                // An Error too: some drivers commit an open transaction when they close the connection.
                rollback(connection, e);
                throw e;
            }
        }
    }

    /** Inserts the marker of the partition; {@code false} when another attempt holds it. */
    private boolean mark(Connection connection, String writeId, int partition) throws SQLException {
        try {
            insertMarker(connection, writeId, partition);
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

    private void insertMarker(Connection connection, String writeId, int part) throws SQLException {
        try (PreparedStatement marker = connection.prepareStatement(
                "INSERT INTO " + commitTable + " (write_id, part, row_count) VALUES (?, ?, 0)")) {
            marker.setString(1, writeId);
            marker.setInt(2, part);
            marker.executeUpdate();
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
