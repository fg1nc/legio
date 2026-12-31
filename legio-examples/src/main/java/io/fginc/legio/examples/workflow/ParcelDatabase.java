package io.fginc.legio.examples.workflow;

import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.jdbc.JdbcSink;
import io.fginc.legio.workflow.ExportDestination;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

/**
 * La base où le workflow de la démo exporte son rapport. Le workflow ne connaît que le nom {@code parcels} :
 * l'adresse et le mot de passe restent ici, sur les membres. Une vraie application les lit dans son environnement.
 */
public final class ParcelDatabase implements ExportDestination {
    static final String TABLE = "late_parcels";

    @Override
    public String name() {
        return "parcels";
    }

    @Override
    public DataSink<Row> open(String table) {
        if (!table.equals(TABLE)) throw new IllegalArgumentException("Table inattendue : " + table);
        return JdbcSink.into(ParcelDatabase::connect, table);
    }

    /** Une base H2 en mémoire, qui vit plus longtemps que les membres de la démo. */
    static Connection connect() throws SQLException {
        return DriverManager.getConnection("jdbc:h2:mem:parcels;LOCK_TIMEOUT=5000", "demo", "");
    }
}
