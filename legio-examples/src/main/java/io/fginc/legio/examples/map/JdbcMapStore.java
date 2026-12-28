package io.fginc.legio.examples.map;

import io.fginc.legio.spi.MapStore;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

/**
 * A {@link MapStore} on one SQL table {@code <table>(k primary key, v)}: what a Legio map backed by
 * a database needs, in plain JDBC. Keys and values are bound with {@code setObject} and read with
 * {@code getObject(column, type)}, so any type the driver maps works (strings, numbers, dates).
 *
 * <p>{@link #store} is an upsert ({@code MERGE INTO}, H2 syntax; {@code INSERT ... ON CONFLICT} in
 * PostgreSQL) and {@link #delete} of a missing row does nothing: Legio may call them twice for the
 * same write (at least once). The batch methods run one JDBC batch in one transaction, so a failed
 * batch leaves the table unchanged and Legio retries it whole.
 *
 * <p>Every data member calls it for the keys it is primary for: give each one an instance on the
 * same database.
 *
 * @param <K> key type
 * @param <V> value type
 */
public final class JdbcMapStore<K, V> implements MapStore<K, V> {

    private final DataSource database;
    private final String table;
    private final Class<K> keyType;
    private final Class<V> valueType;
    private final AtomicInteger batches = new AtomicInteger();

    /** @param table a trusted table name, never user input: it goes into the SQL text */
    public JdbcMapStore(DataSource database, String table, Class<K> keyType, Class<V> valueType) {
        this.database = database;
        this.table = table;
        this.keyType = keyType;
        this.valueType = valueType;
    }

    /** {@code storeAll} and {@code deleteAll} calls so far: what write-behind batching saves. */
    public int batches() {
        return batches.get();
    }

    @Override
    public V load(K key) throws SQLException {
        try (Connection c = database.getConnection();
                PreparedStatement s = c.prepareStatement("SELECT v FROM " + table + " WHERE k = ?")) {
            s.setObject(1, key);
            try (ResultSet r = s.executeQuery()) {
                return r.next() ? r.getObject(1, valueType) : null;
            }
        }
    }

    @Override
    public Map<K, V> loadAll(Collection<K> keys) throws SQLException {
        Map<K, V> found = new LinkedHashMap<>();
        if (keys.isEmpty()) {
            return found;
        }
        String marks = String.join(",", java.util.Collections.nCopies(keys.size(), "?"));
        try (Connection c = database.getConnection();
                PreparedStatement s = c.prepareStatement("SELECT k, v FROM " + table + " WHERE k IN (" + marks + ")")) {
            int i = 1;
            for (K key : keys) {
                s.setObject(i++, key);
            }
            try (ResultSet r = s.executeQuery()) {
                while (r.next()) {
                    found.put(r.getObject(1, keyType), r.getObject(2, valueType));
                }
            }
        }
        return found;
    }

    @Override
    public Iterable<K> loadAllKeys() throws SQLException {
        List<K> keys = new ArrayList<>();
        try (Connection c = database.getConnection();
                PreparedStatement s = c.prepareStatement("SELECT k FROM " + table);
                ResultSet r = s.executeQuery()) {
            while (r.next()) {
                keys.add(r.getObject(1, keyType));
            }
        }
        return keys;
    }

    @Override
    public void store(K key, V value) throws SQLException {
        storeAll(Map.of(key, value));
    }

    @Override
    public void delete(K key) throws SQLException {
        deleteAll(List.of(key));
    }

    @Override
    public void storeAll(Map<K, V> entries) throws SQLException {
        batches.incrementAndGet();
        try (Connection c = database.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement s = c.prepareStatement("MERGE INTO " + table + " (k, v) KEY (k) VALUES (?, ?)")) {
                for (Map.Entry<K, V> e : entries.entrySet()) {
                    s.setObject(1, e.getKey());
                    s.setObject(2, e.getValue());
                    s.addBatch();
                }
                s.executeBatch();
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }

    @Override
    public void deleteAll(Collection<K> keys) throws SQLException {
        batches.incrementAndGet();
        try (Connection c = database.getConnection()) {
            c.setAutoCommit(false);
            try (PreparedStatement s = c.prepareStatement("DELETE FROM " + table + " WHERE k = ?")) {
                for (K key : keys) {
                    s.setObject(1, key);
                    s.addBatch();
                }
                s.executeBatch();
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }
}
