package io.fginc.legio.jdbc;

import java.net.URI;
import java.net.URISyntaxException;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLInvalidAuthorizationSpecException;
import java.sql.SQLNonTransientConnectionException;
import java.util.Properties;
import java.util.logging.Logger;
import org.apache.calcite.avatica.AvaticaClientRuntimeException;
import org.apache.calcite.avatica.AvaticaConnection;
import org.apache.calcite.avatica.DriverVersion;

/**
 * JDBC access to Legio SQL using Avatica Protobuf. Use {@code jdbc:legio://127.0.0.1:8765} for a local
 * server or {@code jdbc:legio:https://db.example.org:8765} for TLS. Supply the optional HTTP Basic
 * credentials as JDBC properties {@code user} and {@code password}, never in the URL.
 */
public final class LegioDriver implements Driver {
    private static final String PREFIX = "jdbc:legio:";

    private static final DriverVersion VERSION = DriverVersion.load(
            RemoteDriver.class, "legio-jdbc.properties", "Legio JDBC Driver", "unknown", "Legio", "unknown");

    private static final class RemoteDriver extends org.apache.calcite.avatica.remote.Driver {
        @Override
        protected DriverVersion createDriverVersion() {
            return VERSION;
        }
    }

    static {
        try {
            DriverManager.registerDriver(new LegioDriver());
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    // Only the authority belongs to the caller. A path, credentials or Avatica options in the
    // connect string would let a client change the target or supply classes for Avatica to load.
    static String endpoint(String url) {
        if (url == null || !url.startsWith(PREFIX) || url.length() > 512 || url.indexOf('%') >= 0) {
            return null;
        }
        String suffix = url.substring(PREFIX.length());
        boolean tls = suffix.startsWith("https://");
        if (!tls && !suffix.startsWith("//")) {
            return null;
        }
        URI uri;
        try {
            uri = new URI(tls ? suffix : "http:" + suffix).parseServerAuthority();
        } catch (URISyntaxException ignored) {
            return null;
        }
        String host = uri.getHost();
        int port = uri.getPort();
        if (host == null
                || port < 1
                || port > 65535
                || uri.getRawUserInfo() != null
                || uri.getRawQuery() != null
                || uri.getRawFragment() != null
                || !(uri.getRawPath().isEmpty() || uri.getRawPath().equals("/"))) {
            return null;
        }
        if (!tls) {
            // Pin localhost without resolving a name through DNS or a system proxy.
            if (host.equalsIgnoreCase("localhost")) {
                host = "127.0.0.1";
            } else if (!host.equals("127.0.0.1") && !host.equals("[::1]")) {
                return null;
            }
        }
        return uri.getScheme() + "://" + host + ":" + port + "/avatica";
    }

    @Override
    public boolean acceptsURL(String url) {
        return endpoint(url) != null;
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (url == null || !url.startsWith(PREFIX)) {
            return null;
        }
        String target = endpoint(url);
        if (target == null) {
            throw new SQLNonTransientConnectionException(
                    "Expected jdbc:legio://127.0.0.1:port or jdbc:legio:https://host:port", "08001");
        }
        // Pass only the supported properties to Avatica. The avatica_*
        // properties stay local and do not appear in the Protobuf OpenConnectionRequest.
        Properties options = new Properties();
        options.setProperty("url", target);
        options.setProperty("serialization", "protobuf");
        options.setProperty("httpclient_factory", LegioHttpClientFactory.class.getName());
        options.setProperty(AvaticaConnection.NUM_EXECUTE_RETRIES_KEY, "1");
        String user = info == null ? "" : info.getProperty("user", "");
        String password = info == null ? "" : info.getProperty("password", "");
        if (!user.isEmpty() || !password.isEmpty()) {
            if (user.isBlank()
                    || user.indexOf(':') >= 0
                    || password.isEmpty()
                    || user.chars().anyMatch(Character::isISOControl)
                    || password.chars().anyMatch(Character::isISOControl)) {
                throw new SQLInvalidAuthorizationSpecException("Invalid Basic authentication credentials", "28000");
            }
            options.setProperty("avatica_user", user);
            options.setProperty("avatica_password", password);
        }
        try {
            return JdbcHandle.connection(new RemoteDriver()
                    .connect(org.apache.calcite.avatica.remote.Driver.CONNECT_STRING_PREFIX, options));
        } catch (AvaticaClientRuntimeException e) {
            if ("28000".equals(e.getSqlState())) {
                throw new SQLInvalidAuthorizationSpecException("Legio authentication failed", "28000", e);
            }
            throw new SQLNonTransientConnectionException("Legio refused the connection", e.getSqlState(), e);
        } catch (RuntimeException e) {
            throw new SQLNonTransientConnectionException("Unable to connect to the Legio SQL server", "08001", e);
        }
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        return new DriverPropertyInfo[] {
            new DriverPropertyInfo("user", info == null ? null : info.getProperty("user")),
            new DriverPropertyInfo("password", null)
        };
    }

    @Override
    public int getMajorVersion() {
        return VERSION.majorVersion;
    }

    @Override
    public int getMinorVersion() {
        return VERSION.minorVersion;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() {
        return Logger.getLogger("io.fginc.legio.jdbc");
    }
}
