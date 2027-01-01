package io.fginc.legio.jdbc.server;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.sql.SqlMaps;
import java.util.Collection;
import java.util.List;
import java.util.Set;

/** Which tables one identity may change. Reading depends on its catalogue. */
sealed interface TableRights {
    /** Whether every session of this identity is read-only. */
    boolean readOnly();

    /** The exact names that a statement may mean by this one, and that this identity may write. */
    List<String> writable(String target);

    boolean writes(String name);

    boolean destroys(String name);

    private static List<String> named(Collection<String> names, String target) {
        return names.stream().filter(target::equalsIgnoreCase).toList();
    }

    /** An account of the configuration. */
    record Granted(Set<String> writes, Set<String> destructive) implements TableRights {
        @Override
        public boolean readOnly() {
            return writes.isEmpty();
        }

        @Override
        public List<String> writable(String target) {
            return named(writes, target);
        }

        @Override
        public boolean writes(String name) {
            return writes.contains(name);
        }

        @Override
        public boolean destroys(String name) {
            return destructive.contains(name);
        }
    }

    /** A caller that the sign-in recognized: each request brings its own rights. */
    record SignedIn(SqlMaps maps) implements TableRights {
        @Override
        public boolean readOnly() {
            return false;
        }

        @Override
        public List<String> writable(String target) {
            // A table that does not exist yet takes the name of the statement, in lower case.
            var names = maps.schema(target).isPresent()
                    ? List.of(target)
                    : named(maps.all().keySet(), target);
            return (names.isEmpty() ? List.of(target) : names)
                    .stream().filter(this::writes).toList();
        }

        @Override
        public boolean writes(String name) {
            return !name.startsWith(LegioConfig.RESERVED_MAP_PREFIX)
                    && JdbcCall.current().rights.write(name);
        }

        @Override
        public boolean destroys(String name) {
            return writes(name) && JdbcCall.current().rights.destroy(name);
        }
    }
}
