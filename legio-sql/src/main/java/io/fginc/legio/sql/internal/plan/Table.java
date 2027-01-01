package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlSchema;
import java.util.Objects;

/** A table of the catalog: what queries call it, its columns, and where its rows are. */
public record Table(String name, SqlSchema schema, Origin origin) {

    public Table {
        Objects.requireNonNull(schema, "schema");
        if (name.isBlank()) {
            throw new IllegalArgumentException("A table needs a name");
        }
    }

    /** Where the rows of a table are. */
    public sealed interface Origin {}

    /** Files or a database. */
    public record Source(DataSource<Row, ?> rows) implements Origin {}

    /** The scalar keys and values of a map. */
    public record MapEntries(String map) implements Origin {}

    /**
     * The values of a map.
     *
     * @param key the column that repeats the key of the map, in the class its type has in results; {@code null} when
     *            none does
     */
    public record MapValues(String map, String key) implements Origin {}
}
