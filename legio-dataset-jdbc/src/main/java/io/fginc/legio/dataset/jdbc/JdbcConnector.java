package io.fginc.legio.dataset.jdbc;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Objects;

/**
 * Opens connections to a database, on every member that reads or writes a partition. It travels
 * with the dataset's job, by Java serialization: a member opens its own connections, and the JDBC
 * driver must be on its classpath.
 *
 * <p><b>Secrets.</b> Whatever the connector holds travels with the job and is kept in the cluster
 * while the job runs, like the rest of its plan: prefer a connector that reads its password on the
 * member (an environment variable, a file) to one that carries it.
 */
@FunctionalInterface
public interface JdbcConnector extends Serializable {

    /// {@return A new connection, closed by the caller}
    ///
    /// @throws SQLException if the database connection cannot be opened
    Connection connect() throws SQLException;

    /// Connections from [DriverManager] to `url`, credentials included in the URL if needed.
    ///
    /// @param url JDBC URL used to establish a connection
    /// @return a factory for connections to the specified database
    static JdbcConnector url(String url) {
        return new Url(url, null, null);
    }

    /// Connections from [DriverManager] to `url` as `user`, with the password read on each member from
    /// environment variable `passwordVariable`.
    ///
    /// @param url JDBC URL used to establish a connection
    /// @param user database login name
    /// @param passwordVariable environment variable containing the password on the executing node
    /// @return a factory for connections to the specified database
    static JdbcConnector url(String url, String user, String passwordVariable) {
        return new Url(url, Objects.requireNonNull(user, "user"), Objects.requireNonNull(passwordVariable, "variable"));
    }

    /** {@link DriverManager} connections; the password, if any, from an environment variable of the member. */
    record Url(String url, String user, String passwordVariable) implements JdbcConnector {
        /// Configures connections to the database identified by the JDBC URL.
        ///
        /// @param url JDBC URL used to establish a connection
        /// @param user database login name
        /// @param passwordVariable environment variable containing the password on the executing node
        public Url {
            Objects.requireNonNull(url, "url");
        }

        @Override
        public Connection connect() throws SQLException {
            if (user == null) {
                return DriverManager.getConnection(url);
            }
            String password = System.getenv(passwordVariable);
            if (password == null) {
                throw new SQLException("Environment variable " + passwordVariable + " is not set on this member");
            }
            return DriverManager.getConnection(url, user, password);
        }

        @Override
        public String toString() {
            // A JDBC URL may contain credentials, including in driver-specific options.
            return "JdbcConnector.Url[redacted]";
        }
    }
}
