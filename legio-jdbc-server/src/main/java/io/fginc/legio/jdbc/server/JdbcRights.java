package io.fginc.legio.jdbc.server;

/**
 * What a caller recognized by {@link JdbcServer.Builder#signIn} may do. Asked several times for each request, page
 * fetches included: answer from memory. The server never asks for Legio's own maps.
 */
public interface JdbcRights {
    /** Whether the caller may use JDBC at all. */
    default boolean connect() {
        return true;
    }

    /** Whether the caller sees this map and reads all its rows. */
    boolean read(String map);

    /** Whether the caller may create this table, add columns to it and change its rows. */
    boolean write(String map);

    /** Whether the caller may also empty and drop this table. */
    default boolean destroy(String map) {
        return false;
    }
}
