package io.fginc.legio.workflow;

import app.desk.Desk;
import app.desk.Reporting;
import app.flow.Lines;
import io.fginc.legio.LegioNode;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.Snapshot;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

/// The cluster of [WorkflowCluster], with a database and a directory that outlive it.
abstract class ExportCluster extends WorkflowCluster {
    /// The rows of [#numbers].
    static final List<String> ROWS =
            LongStream.range(0, 100).mapToObj(i -> i + "," + 10 * i).sorted().toList();

    Connection database;
    Path files;

    @BeforeEach
    void openDestinations() throws Exception {
        Desk.reset();
        Desk.database = "jdbc:h2:mem:" + UUID.randomUUID() + ";LOCK_TIMEOUT=500";
        database = Reporting.connect(); // kept open, since the database ends with its last connection
        execute("CREATE TABLE daily_amounts (id BIGINT, amount BIGINT)"); // no key: a second copy would show
        files = tmp.resolve("files");
    }

    @AfterEach
    void closeDestinations() throws Exception {
        Desk.reset();
        database.close();
    }

    void execute(String sql) throws SQLException {
        try (var statement = database.createStatement()) {
            statement.execute(sql);
        }
    }

    List<String> query(String sql) throws SQLException {
        var rows = new ArrayList<String>();
        try (var statement = database.createStatement();
                var found = statement.executeQuery(sql)) {
            while (found.next()) {
                String row = found.getString(1);
                for (int i = 2; i <= found.getMetaData().getColumnCount(); i++) row += "," + found.getString(i);
                rows.add(row);
            }
        }
        return rows.stream().sorted().toList();
    }

    List<String> inserted() throws SQLException {
        return query("SELECT id, amount FROM daily_amounts");
    }

    static Snapshot numbers(LegioNode node) throws Exception {
        node.<Long, Long>memberMap("numbers")
                .putAll(LongStream.range(0, 100).boxed().collect(Collectors.toMap(i -> i, i -> 10 * i)));
        return DurableBatches.on(node, "objects").freeze("numbers", "numbers");
    }

    Workflow.Builder named(LegioNode node, String id) throws Exception {
        return Workflow.named(id, code(node, "1"));
    }

    Lines lines(String step, Output<Long, Long> from) {
        return new Lines(calls, step, -1, -1, from);
    }
}
