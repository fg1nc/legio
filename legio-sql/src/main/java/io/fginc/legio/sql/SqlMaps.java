package io.fginc.legio.sql;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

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
 * by default kept only in memory. Repeating one changes nothing. Declaring neither creates the map nor checks its rows: a query fails
 * on a row that does not match. {@link LegioSql#withMap} does not need a declaration.
 *
 * <p>Threads can share an instance.
 */
public final class SqlMaps {

    /** Exact internal map name for members opting into catalogue persistence. */
    public static final String DECLARED = LegioConfig.RESERVED_MAP_PREFIX + ".sql.maps";

    private final LegioMap<String, Object> declared;

    private SqlMaps(LegioMap<String, Object> declared) {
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
        // Preserve the original wire format for Java declarations. A managed definition
        // reserves the same key atomically and must never be downgraded by a declaration.
        Object previous = declared.putIfAbsent(map, schema);
        if (previous == null || previous.equals(schema)) return;
        if (!(previous instanceof SqlSchema) || !declared.replace(map, previous, schema)) {
            throw new IllegalStateException("Managed table or concurrent declaration");
        }
    }

    /// Forgets the columns of a map. The map keeps its entries.
    ///
    /// @param map name of the map
    /// @return whether it was declared
    public boolean remove(String map) {
        Object previous = declared.get(map);
        return previous instanceof SqlSchema && declared.remove(map, previous);
    }

    /** A single catalogue read. Java declarations have no managed identity.
     * @param schema declared columns
     * @param managed constraints and identity of a managed table, if any
     */
    public record Definition(SqlSchema schema, Optional<Managed> managed) {}

    /** Read the schema and the creation identity together, even during concurrent DDL.
     * @param map exact map name
     * @return the current declaration, if any
     */
    public Optional<Definition> definition(String map) {
        return Optional.ofNullable(declared.get(map))
                .map(value -> new Definition(
                        columns(value), value instanceof Managed managed ? Optional.of(managed) : Optional.empty()));
    }

    /// The columns declared for a map.
    ///
    /// @param map name of the map, in its exact case
    /// @return its columns, empty when it is not declared
    public Optional<SqlSchema> schema(String map) {
        return Optional.ofNullable(declared.get(map)).map(SqlMaps::columns);
    }

    /// {@return the columns of every declared map, by name}
    public Map<String, SqlSchema> all() {
        Map<String, SqlSchema> all = new TreeMap<>();
        declared.forEach((name, value) -> all.put(name, columns(value)));
        return all;
    }

    private static SqlSchema columns(Object value) {
        return value instanceof Managed table ? table.schema() : (SqlSchema) value;
    }

    /** Immutable definition of a SQL-owned map. Its primary key is also a column in each row.
     * @param id unique identity of this version of the definition
     * @param schema ordered columns
     * @param key primary key column
     * @param required non-null columns including the key
     * @param lengths bounded VARCHAR columns and their limits in code points
     */
    public record Managed(UUID id, SqlSchema schema, String key, Set<String> required, Map<String, Integer> lengths)
            implements Serializable {
        /** Validate the definition before it can enter the cluster catalogue. */
        public Managed {
            Objects.requireNonNull(id);
            required = Set.copyOf(required);
            lengths = Map.copyOf(lengths);
            var names = schema.columns().stream().map(SqlColumn::name).toList();
            if (!required.contains(key) || !names.containsAll(required) || !names.containsAll(lengths.keySet())) {
                throw new IllegalArgumentException("Invalid constraints");
            }
            for (var c : schema.columns()) {
                var length = lengths.get(c.name());
                if (length != null && (!c.type().equals(SqlType.VARCHAR) || length < 1))
                    throw new IllegalArgumentException("Invalid VARCHAR length");
            }
        }

        /// {@return the same definition with a fresh identity, including on repeated CREATE execution}
        public Managed renewed() {
            return new Managed(UUID.randomUUID(), schema, key, required, lengths);
        }
    }

    /** Reserve an unused catalogue name for a managed table.
     * @param map exact name of the application map
     * @param table immutable definition
     * @return false if already declared or reserved
     */
    public boolean create(String map, Managed table) {
        if (map.isBlank() || map.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
            throw new IllegalArgumentException("Invalid table name");
        return declared.putIfAbsent(map, Objects.requireNonNull(table)) == null;
    }

    /// Append one nullable column without rewriting the map. A different definition, including
    /// one created again under the same name, can never be overwritten by this operation.
    ///
    /// @param map exact name of the managed table
    /// @param expected definition at preparation time
    /// @param column new column
    /// @param length maximum number of code points for a bounded VARCHAR, null otherwise
    /// @return false if the table has changed or no longer exists
    public boolean addColumn(String map, Managed expected, SqlColumn column, Integer length) {
        var columns = new ArrayList<>(expected.schema().columns());
        columns.add(new SqlColumn(column.name(), column.type(), true));
        var lengths = new HashMap<>(expected.lengths());
        if (length != null) lengths.put(column.name(), length);
        var next = new Managed(UUID.randomUUID(), new SqlSchema(columns), expected.key(), expected.required(), lengths);
        return declared.replace(map, expected, next);
    }

    /// Complete a managed table clear after the caller has validated and removed all rows.
    /// The caller must prevent competing writes. A successful truncate invalidates old
    /// statements while preserving the schema, constraints and primary key.
    ///
    /// @param data the backing map
    /// @param expected managed definition observed before clearing the rows
    /// @param drop remove the definition instead of keeping the empty table
    /// @return false if the map is not empty or its definition changed
    public boolean finishClear(LegioMap<?, ?> data, Managed expected, boolean drop) {
        Objects.requireNonNull(expected);
        if (!data.isEmpty()) return false;
        if (drop) return declared.remove(data.name(), expected);
        return declared.replace(data.name(), expected, expected.renewed());
    }

    /** Look up a managed definition. A Java schema alone never authorizes mutations.
     * @param map exact map name
     * @return the managed definition, if any
     */
    public Optional<Managed> managed(String map) {
        return declared.get(map) instanceof Managed table ? Optional.of(table) : Optional.empty();
    }
}
