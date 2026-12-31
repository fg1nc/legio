package io.fginc.legio.jdbc;

import java.io.UncheckedIOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.Statement;
import org.apache.calcite.avatica.AvaticaClientRuntimeException;

/**
 * Avatica translates errors during execution but lets RPC failures escape unchecked during
 * ResultSet.next() and close(). Keep the same SQLException boundary on every remote handle.
 */
final class JdbcHandle implements InvocationHandler {
    private final Object delegate;
    private final Object parent;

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

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        String name = method.getName();
        if (name.equals("equals")) return proxy == args[0];
        if (name.equals("hashCode")) return System.identityHashCode(proxy);
        if (name.equals("unwrap") && ((Class<?>) args[0]).isInstance(proxy)) return proxy;
        if (name.equals("isWrapperFor") && ((Class<?>) args[0]).isInstance(proxy)) return true;
        Object result;
        try {
            result = method.invoke(delegate, args);
        } catch (InvocationTargetException failure) {
            var cause = failure.getCause();
            if (cause instanceof AvaticaClientRuntimeException rpc) {
                throw new SQLException(rpc.getMessage(), rpc.getSqlState(), rpc.getErrorCode(), rpc);
            }
            if (cause instanceof UncheckedIOException io) {
                throw new SQLRecoverableException("Lost the Legio SQL connection", "08006", io);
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
