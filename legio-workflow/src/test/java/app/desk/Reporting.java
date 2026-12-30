package app.desk;

import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.jdbc.JdbcSink;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.workflow.ExportDestination;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

/// The tables of a database.
public final class Reporting implements ExportDestination {
    @Override
    public String name() {
        return "reporting";
    }

    @Override
    public DataSink<Row> open(String table) {
        if (!table.startsWith("daily_")) throw new IllegalArgumentException("Not for " + Desk.PASSWORD);
        return new Desk.Watched(JdbcSink.into(Reporting::connect, table));
    }

    public static Connection connect() throws SQLException {
        return DriverManager.getConnection(Desk.database, "desk", Desk.PASSWORD);
    }

    @Override
    public Capability service() {
        return Desk.service(ExportDestination.super.service());
    }
}
