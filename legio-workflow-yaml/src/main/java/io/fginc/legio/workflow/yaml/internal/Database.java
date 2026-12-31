package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.jdbc.JdbcConnector;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// A database that the members know by its name. For `ventes`, each of them has these environment variables:
///
/// - `LEGIO_WORKFLOW_DATABASE_VENTES_URL`, the JDBC URL. The system property `legio.workflow.database.ventes.url`
///   goes first
/// - `LEGIO_WORKFLOW_DATABASE_VENTES_USER`, optional. The property `legio.workflow.database.ventes.user` goes first
/// - `LEGIO_WORKFLOW_DATABASE_VENTES_PASSWORD`, optional, without a property: the command line of a process is public
///
/// Only the name travels and is kept on disk.
public record Database(String name) implements JdbcConnector {
    private static final Logger LOG = LoggerFactory.getLogger(Database.class);
    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9_]{0,39}");
    private static final Pattern SQL_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*(\\.[A-Za-z_][A-Za-z0-9_$]*){0,3}");

    public static boolean isName(String name) {
        return NAME.matcher(name).matches();
    }

    /// Whether a statement can hold this name of a table or a column as it is.
    public static boolean isSqlName(String name) {
        return SQL_NAME.matcher(name).matches();
    }

    private String variable(String setting) {
        return "LEGIO_WORKFLOW_DATABASE_" + name.toUpperCase(Locale.ROOT) + "_" + setting.toUpperCase(Locale.ROOT);
    }

    private String setting(String setting) {
        return System.getProperty("legio.workflow.database." + name + "." + setting, System.getenv(variable(setting)));
    }

    @Override
    public Connection connect() throws SQLException {
        String url = setting("url");
        if (url == null || url.isBlank()) {
            throw new IllegalStateException(
                    "This member does not know the database '" + name + "': set " + variable("url"));
        }
        String user = setting("user");
        return user == null
                ? DriverManager.getConnection(url)
                : DriverManager.getConnection(url, user, System.getenv().getOrDefault(variable("password"), ""));
    }

    private static String kind(SQLException failure) {
        String state = failure.getSQLState();
        return state == null || state.length() < 2 ? "" : state.substring(0, 2);
    }

    /// Whether the same request would fail again: a value, a constraint, or a table or a column that is missing.
    static boolean isRefusal(SQLException failure) {
        return Set.of("22", "23", "42").contains(kind(failure));
    }

    /// {@return what a failure means, without the address, the user or the password that a driver can put in its
    /// message} The log of this member has the whole failure.
    String explain(Throwable failure) {
        return "database '" + name + "': " + explained(failure);
    }

    /// The same, for a database that is not known.
    static String explained(Throwable failure) {
        SQLException sql = null;
        for (var cause = failure; cause != null && sql == null; cause = cause.getCause()) {
            if (cause instanceof SQLException found) sql = found;
        }
        if (sql == null) return failure.getMessage();
        LOG.warn("A database fails", failure);
        String state = sql.getSQLState() == null ? "" : sql.getSQLState();
        return switch (kind(sql)) {
                    case "08" -> "it does not answer";
                    case "28" -> "it refuses the user or the password";
                    case "22" -> "it refuses a value (state " + state + ")";
                    case "23" -> "it refuses a row that breaks a constraint (state " + state + ")";
                    // A table or a column that does not exist, or a missing right.
                    case "42" ->
                        "it refuses the request, "
                                + String.valueOf(sql.getMessage())
                                        .lines()
                                        .findFirst()
                                        .orElse("");
                    default -> "it fails" + (state.isEmpty() ? "" : " (state " + state + ")");
                }
                + ". The log of the member has the details";
    }
}
