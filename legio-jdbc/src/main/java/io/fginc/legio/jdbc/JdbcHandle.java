package io.fginc.legio.jdbc;

import java.io.UncheckedIOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.calcite.avatica.AvaticaClientRuntimeException;
import org.apache.calcite.avatica.AvaticaStatement;
import org.apache.calcite.avatica.remote.Service;

/**
 * Avatica translates errors during execution but lets RPC failures escape unchecked during
 * ResultSet.next() and close(). Keep the same SQLException boundary on every remote handle.
 */
final class JdbcHandle implements InvocationHandler {
    private static final Pattern BATCH_COUNTS = Pattern.compile("LEGIO_BATCH_V1\\[([01]{0,256})]");
    private final Object delegate;
    private final Object parent;

    private enum Stop {
        CANCELED,
        TIMED_OUT
    }

    // On a statement: the read in progress, and why its query was stopped. Both under this monitor.
    private Object reading;
    private Stop stop;

    private JdbcHandle(Object delegate, Object parent) {
        this.delegate = delegate;
        this.parent = parent;
    }

    static Connection connection(Connection target) {
        return Connection.class.cast(wrap(Connection.class, target, null));
    }

    private static Object wrap(Class<?> type, Object target, Object owner) {
        return Proxy.newProxyInstance(
                JdbcHandle.class.getClassLoader(), new Class<?>[] {type}, new JdbcHandle(target, owner));
    }

    // PreparedStatement wraps Avatica failures in SQLException, Statement can pass them through.
    // The failed request cannot be retried safely, even when no counts came back.
    private static BatchUpdateException batchFailure(Throwable cause) {
        String state = "HY000";
        int code = -1;
        String message = "JDBC batch failed";
        for (Throwable next = cause; next != null; next = next.getCause()) {
            if (next instanceof BatchUpdateException batch) return batch;
            if (next instanceof AvaticaClientRuntimeException rpc) {
                state = rpc.getSqlState();
                code = rpc.getErrorCode();
                message = rpc.getMessage();
                break;
            }
            if (next instanceof UncheckedIOException) {
                return new BatchUpdateException(
                        "Lost the JDBC batch response. Check rows before retrying", "40003", -1, new int[0], cause);
            }
            if (next instanceof SQLException sql) {
                state = sql.getSQLState();
                code = sql.getErrorCode();
                message = sql.getMessage();
            }
        }
        var marker = BATCH_COUNTS.matcher(message == null ? "" : message);
        int[] counts = new int[0];
        if (marker.find()) {
            counts = marker.group(1).chars().map(digit -> digit - '0').toArray();
            message = marker.replaceFirst("");
        }
        return new BatchUpdateException(message, state, code, counts, cause);
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        String name = method.getName();
        if (name.equals("equals")) return proxy == args[0];
        if (name.equals("hashCode")) return System.identityHashCode(proxy);
        if (name.equals("unwrap") && ((Class<?>) args[0]).isInstance(proxy)) return proxy;
        if (name.equals("isWrapperFor") && ((Class<?>) args[0]).isInstance(proxy)) return true;
        // Avatica 1.28 has no getPrimaryKeys RPC. Reuse its metadata channel and an
        // unadvertised catalog/type pair understood only by Legio. A server predating
        // this extension returns ordinary table metadata; keep Avatica's empty key set.
        if (name.equals("getPrimaryKeys") && delegate instanceof DatabaseMetaData) {
            String catalog = (String) args[0];
            String schema = (String) args[1];
            String table = (String) args[2];
            if ((catalog == null || catalog.isEmpty())
                    && (schema == null || schema.isEmpty())
                    && table != null
                    && !table.isEmpty()) {
                ResultSet keys = ((DatabaseMetaData) proxy)
                        .getTables("__legio.jdbc", null, table, new String[] {"PRIMARY_KEYS_V1"});
                if (keys.getMetaData().getColumnCount() == 6
                        && "KEY_SEQ".equals(keys.getMetaData().getColumnLabel(5))) return keys;
                keys.close();
            }
        }
        // Avatica defers session property changes and its batch RPC does not flush them.
        if (name.equals("setAutoCommit") && Boolean.FALSE.equals(args[0])) {
            throw new SQLFeatureNotSupportedException("Legio JDBC requires autocommit", "0A000");
        }
        if (delegate instanceof AvaticaStatement statement) {
            if (name.equals("cancel")) {
                var open = statement.getResultSet();
                stop(statement, null, Stop.CANCELED, open != null && !open.isClosed());
                return null;
            }
            if (name.startsWith("execute")) return execute(this, statement, proxy, method, args);
        }
        if (name.equals("next")
                && parent instanceof Statement
                && Proxy.getInvocationHandler(parent) instanceof JdbcHandle owner
                && owner.delegate instanceof AvaticaStatement statement) {
            return execute(owner, statement, proxy, method, args);
        }
        return call(proxy, method, args);
    }

    /**
     * Calls a method that runs a query or waits for its rows. The server answers such a wait every few
     * seconds and Avatica asks again inside the call, without looking at {@code cancel} or at the query
     * timeout: closing the statement on the server is what ends the wait, and the job with it.
     */
    private static Object execute(
            JdbcHandle owner, AvaticaStatement statement, Object proxy, Method method, Object[] args) throws Throwable {
        boolean read = switch (method.getName()) {
            case "execute", "executeQuery", "next" -> true;
            default -> false;
        };
        int seconds = read && !statement.isClosed() ? statement.getQueryTimeout() : 0;
        var call = new CompletableFuture<Void>();
        synchronized (owner) {
            if (owner.stop != null) throw owner.stopped(null);
            if (read) owner.reading = call;
        }
        if (seconds > 0) owner.expireAfter(seconds, statement, call);
        try {
            return ((JdbcHandle) Proxy.getInvocationHandler(proxy)).call(proxy, method, args);
        } catch (SQLException failure) {
            synchronized (owner) {
                // Any other state is the outcome of the statement itself, which ended before it was stopped.
                boolean closed = "24000".equals(failure.getSQLState()) || "07000".equals(failure.getSQLState());
                if (read && closed && owner.stop != null) throw owner.stopped(failure);
            }
            throw failure;
        } finally {
            synchronized (owner) {
                if (read) owner.reading = null;
            }
            call.complete(null);
        }
    }

    private SQLException stopped(SQLException cause) {
        return stop == Stop.CANCELED
                ? new SQLException("Statement canceled. Open another one", "57014", cause)
                : new SQLTimeoutException("Query timeout reached. Open another statement", "HYT00", cause);
    }

    private void expireAfter(int seconds, AvaticaStatement statement, CompletableFuture<Void> call) {
        var ended = call.copy().thenApply(done -> false);
        ended.completeOnTimeout(true, seconds, TimeUnit.SECONDS).thenAccept(late -> {
            if (late)
                CompletableFuture.runAsync(() -> {
                    try {
                        stop(statement, call, Stop.TIMED_OUT, false);
                    } catch (SQLException unreachable) {
                        expireAfter(1, statement, call);
                    }
                });
        });
    }

    /** Stops the query of {@code call}, or whichever is read or still open when it is null. */
    private void stop(AvaticaStatement statement, Object call, Stop reason, boolean open) throws SQLException {
        synchronized (this) {
            if (stop != null || (call == null ? reading == null && !open : reading != call)) return;
            stop = reason;
        }
        try {
            // AvaticaStatement.close would wait for the request in progress.
            statement
                    .connection
                    .getService()
                    .apply(new Service.CloseStatementRequest(statement.handle.connectionId, statement.handle.id));
        } catch (RuntimeException failure) {
            synchronized (this) {
                stop = null;
            }
            throw new SQLRecoverableException("Unable to stop the query on the Legio SQL server", "08006", failure);
        }
    }

    private Object call(Object proxy, Method method, Object[] args) throws Throwable {
        String name = method.getName();
        Object result;
        try {
            result = method.invoke(delegate, args);
            if (name.equals("setReadOnly") && proxy instanceof Connection connection) connection.isReadOnly();
        } catch (InvocationTargetException failure) {
            var cause = failure.getCause();
            if (name.equals("executeBatch") || name.equals("executeLargeBatch")) throw batchFailure(cause);
            if (cause instanceof AvaticaClientRuntimeException rpc) {
                throw new SQLException(rpc.getMessage(), rpc.getSqlState(), rpc.getErrorCode(), rpc);
            }
            // Avatica sometimes wraps transport failures in a SQLException without a SQLState.
            for (Throwable next = cause; next != null; next = next.getCause()) {
                if (next instanceof UncheckedIOException) {
                    if (name.equals("execute") || name.equals("executeUpdate") || name.equals("executeLargeUpdate")) {
                        throw new SQLException("Unknown statement outcome. Check before retrying", "40003", cause);
                    }
                    throw new SQLRecoverableException("Lost the Legio SQL connection", "08006", cause);
                }
            }
            throw cause;
        }
        var type = method.getReturnType();
        if (result != null
                && (type == Connection.class
                        || type == DatabaseMetaData.class
                        || type == ResultSet.class
                        || Statement.class.isAssignableFrom(type))) {
            if (type.isInstance(parent) && ((JdbcHandle) Proxy.getInvocationHandler(parent)).delegate == result) {
                return parent;
            }
            return wrap(type, result, proxy);
        }
        return result;
    }
}
