package io.fginc.legio.sql;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * The columns of maps whose values are {@link io.fginc.legio.dataset.api.Row}s, declared once for the whole cluster. SQL Studio, in
 * {@code legio-console}, lists the maps declared here as tables.
 *
 * <pre>{@code
 * SqlMaps.of(legio).declare("clients", SqlSchema.of(
 *         new SqlColumn("id", SqlType.BIGINT),
 *         new SqlColumn("city", SqlType.VARCHAR)));
 * }</pre>
 *
 * <p>Declare a map each time the application starts: declarations are replicated like the entries of a map, but
 * neither kept on disk nor in backups. Repeating one changes nothing. Declaring neither creates the map nor checks its rows: a query fails
 * on a row that does not match. {@link LegioSql#withMap} does not need a declaration.
 *
 * <p>Threads can share an instance.
 */
public final class SqlMaps {

    private static final String DECLARED = LegioConfig.RESERVED_MAP_PREFIX + ".sql.maps";

    private final LegioMap<String, SqlSchema> declared;

    private SqlMaps(LegioMap<String, SqlSchema> declared) {
        this.declared = declared;
    }

    /// The declarations of the cluster `legio` is a member of.
    ///
    /// @param legio any member, holding data or not
    /// @return the declarations, shared by all members
    public static SqlMaps of(LegioNode legio) {
        return new SqlMaps(legio.memberMap(DECLARED));
    }

    /// Declares the columns of a map, in place of those declared before.
    ///
    /// @param map name of the map, which may not exist yet
    /// @param schema the columns queries can use
    /// @throws IllegalArgumentException when the name is blank or reserved to Legio
    public void declare(String map, SqlSchema schema) {
        Objects.requireNonNull(schema, "schema");
        if (map.isBlank() || map.startsWith(LegioConfig.RESERVED_MAP_PREFIX)) {
            throw new IllegalArgumentException("Not the name of an application's map: '" + map + "'");
        }
        declared.put(map, schema);
    }

    /// Forgets the columns of a map. The map keeps its entries.
    ///
    /// @param map name of the map
    /// @return whether it was declared
    public boolean remove(String map) {
        return declared.remove(map) != null;
    }

    /// The columns declared for a map.
    ///
    /// @param map name of the map, in its exact case
    /// @return its columns, empty when it is not declared
    public Optional<SqlSchema> schema(String map) {
        return Optional.ofNullable(declared.get(map));
    }

    /// {@return the columns of every declared map, by name}
    public Map<String, SqlSchema> all() {
        Map<String, SqlSchema> all = new TreeMap<>();
        declared.forEach(all::put);
        return all;
    }
}
