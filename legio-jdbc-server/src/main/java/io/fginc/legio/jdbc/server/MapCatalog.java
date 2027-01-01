package io.fginc.legio.jdbc.server;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * Discovery is read-only. Never infer a key, publish internals or broaden an explicit grant.
 *
 * @param names the maps to publish, or null for every declared one that the caller of the request may read
 */
record MapCatalog(LegioNode node, SqlMaps maps, Set<String> names, boolean discover)
        implements Supplier<Map<String, SqlSchema>> {
    static final class Snapshot extends TreeMap<String, SqlSchema> {
        private final Set<String> entries = new HashSet<>();
        private final Map<String, SqlMaps.Managed> managed = new HashMap<>();

        SqlMaps.Managed managed(String name) {
            return managed.get(name);
        }

        Snapshot() {
            super(String.CASE_INSENSITIVE_ORDER);
        }

        boolean scalar(String name) {
            return entries.contains(name);
        }
    }

    @Override
    public Map<String, SqlSchema> get() {
        var allowed = new Snapshot();
        var selected = names;
        if (names == null || discover && names.isEmpty()) {
            var all = new HashSet<>(maps.all().keySet());
            if (discover) {
                for (var map : node.clusterInfo().join().maps()) {
                    if (!map.name().startsWith(LegioConfig.RESERVED_MAP_PREFIX) && map.entries() > 0)
                        all.add(map.name());
                }
            }
            selected = all;
        }
        var rights = names == null ? JdbcCall.current().rights : null;
        for (String name : selected) {
            if (name.startsWith(LegioConfig.RESERVED_MAP_PREFIX)) continue;
            if (rights != null && !rights.read(name)) continue;
            var declaration = maps.definition(name);
            declaration.flatMap(SqlMaps.Definition::managed).ifPresent(table -> allowed.managed.put(name, table));
            SqlSchema schema =
                    declaration.map(SqlMaps.Definition::schema).orElseGet(() -> discover ? infer(name, allowed) : null);
            if (schema != null && allowed.put(name, schema) != null)
                throw ReadMeta.error("42702", "Ambiguous SQL table name");
        }
        return allowed;
    }

    private SqlSchema infer(String name, Snapshot snapshot) {
        // Bound discovery to a single sample. Dataset validates actual values during SELECT.
        var items = node.memberMap(name).page(null, 32).items();
        if (items.isEmpty()) return null;
        if (!(items.getFirst().getValue() instanceof Row first)) {
            var key = type(items.getFirst().getKey());
            var value = type(items.getFirst().getValue());
            if (key == null || value == null) return null;
            for (var item : items) {
                if (!key.equals(type(item.getKey())) || !value.equals(type(item.getValue()))) return null;
            }
            snapshot.entries.add(name);
            return SqlSchema.of(new SqlColumn("map_key", key), new SqlColumn("map_value", value));
        }
        if (first.size() == 0 || first.size() > 256) return null;
        var types = new SqlType[first.size()];
        for (var item : items) {
            if (!(item.getValue() instanceof Row row) || !first.columns().equals(row.columns())) return null;
            for (int i = 0; i < row.size(); i++) {
                if (row.get(i) == null) continue;
                var kind = type(row.get(i));
                if (kind == null || (types[i] != null && !types[i].equals(kind))) return null;
                types[i] = kind;
            }
        }
        var columns = new ArrayList<SqlColumn>();
        for (int i = 0; i < types.length; i++) {
            if (types[i] == null || first.columns().get(i).isBlank()) return null;
            columns.add(new SqlColumn(first.columns().get(i), types[i]));
        }
        try {
            return new SqlSchema(columns);
        } catch (IllegalArgumentException incompatible) {
            return null;
        }
    }

    private static SqlType type(Object value) {
        return switch (value) {
            case Boolean ignored -> SqlType.BOOLEAN;
            case String ignored -> SqlType.VARCHAR;
            case Integer ignored -> SqlType.INTEGER;
            case Long ignored -> SqlType.BIGINT;
            case Double ignored -> SqlType.DOUBLE;
            case LocalDate ignored -> SqlType.DATE;
            case BigDecimal n
            when n.scale() >= 0 && n.scale() <= 38 && n.precision() <= 38 -> SqlType.decimal(38, n.scale());
            case null, default -> null;
        };
    }
}
