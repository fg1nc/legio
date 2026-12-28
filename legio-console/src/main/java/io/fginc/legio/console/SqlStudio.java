package io.fginc.legio.console;

import io.fginc.legio.reports.Json;
import java.io.IOException;

/**
 * SQL Studio on the console's page.
 *
 * <p>A query names a table by the last part of its directory ({@code FROM ventes}) or by its location
 * ({@code FROM "legio:/data/ventes"}), a directory of Parquet files or one file. A map whose columns are declared with
 * {@link io.fginc.legio.sql.SqlMaps} is a table too, by its name or as {@code "map:clients"}, and so are the database tables
 * of {@link JdbcTables}, as {@code "jdbc:shop.public.clients"}. An
 * {@code http} or {@code https} URL names a file that is first copied into the cluster. Bad input is an
 * {@link IllegalArgumentException} with a message for the user.
 */
interface SqlStudio extends AutoCloseable {

    /** How the rows of joined tables are brought together, as the user asks. The result is the same. */
    enum Joins {
        /** The small table is copied to every member when it is expected to fit the default limit of {@code LegioSql}. */
        AUTO,
        /** The same, with a higher limit. A table that can never be copied is still redistributed. */
        COPY,
        /** Both tables are redistributed. */
        REDISTRIBUTE;

        /** The choice {@code name} gives, {@link #AUTO} for null. */
        static Joins of(String name) {
            if (name == null) return AUTO;
            for (Joins choice : values()) {
                if (choice.name().equals(name)) return choice;
            }
            throw new IllegalArgumentException("Parameter joins is AUTO, COPY or REDISTRIBUTE");
        }
    }

    /** Where the page reads {@link #tables}. */
    String TABLES = "/api/sql/tables";

    /** Where the page reads {@link #table}. */
    String TABLE = "/api/sql/table";

    /** Where the page posts a query for {@link #explain}. */
    String EXPLAIN = "/api/sql/explain";

    /** Where the page posts a query for {@link #run}, and reads {@link #state}. */
    String RUN = "/api/sql/run";

    /** Where the page posts the id of a query for {@link #cancel}. */
    String CANCEL = "/api/sql/cancel";

    /**
     * The tables found in the cluster's file trees: {@code {"tables":[{"name":"ventes","path":"data/ventes",
     * "files":4}],"complete":true}}, by path, then the declared maps, {@code {"name":"clients","path":"map:clients",
     * "kind":"map"}}, then the tables each database lists,
     * {@code {"name":"clients","path":"jdbc:shop.public.clients","kind":"jdbc","database":"shop"}}. {@code "errors"} says
     * which databases did not answer. Not complete when there was too much to look through.
     */
    Json tables() throws IOException;

    /**
     * The columns of a table, as its files describe them: {@code {"path":"data/ventes","columns":[{"name":"ville",
     * "type":"VARCHAR"}],"files":4,"checked":4,"rows":3000}}. A column queries cannot read has
     * {@code "unsupported"}, what the files hold, instead of a type. {@code "different"} names the first file whose
     * columns are not those of the first one. {@code rows} counts the files checked. A map has its
     * {@code columns} and {@code rows}, a database table its {@code columns} and {@code "database"}, both a {@code "kind"}.
     *
     * @param path as {@link #tables} gives it
     * @throws java.nio.file.NoSuchFileException when there is no such table
     */
    Json table(String path) throws IOException;

    /** The dataset plan of a query, without running it: {@code {"requested":"AUTO","plan":"stage 0: ..."}}. */
    Json explain(String sql, Joins joins) throws IOException;

    /**
     * Starts a query and answers its {@link #state}, where a query refused is {@code "failed"}.
     *
     * @throws IllegalStateException when another one is running
     */
    Json run(String sql, Joins joins);

    /**
     * The last query: {@code {"id":"..","state":"running","job":"..","millis":12}}. Once {@code "done"}, also
     * {@code "columns":[{"name":"ville","type":"VARCHAR"}],"rows":[["Paris"]],"truncated":false}, each value as text
     * or null. The other states are {@code "failed"}, with {@code "error"}, {@code "cancelled"}, {@code "timeout"}, and
     * {@code "none"} before the first query. {@code "requested"} is the {@link Joins} asked for.
     *
     * <p>A query with joins that is done also has {@code "joins":[{"left":["v"],"right":["c"],"planned":"COPY_RIGHT",
     * "used":"REDISTRIBUTE"}]}, without {@code "used"} when it is not known, and {@code "runs"}: the last run of this
     * query for each choice, this one included, as {@code {"requested":"AUTO","millis":12,"used":["COPY_RIGHT"],
     * "abandoned":false,"writtenBytes":800,"receivedBytes":0}}. A field that was not measured is absent; 0 is a measure.
     */
    Json state();

    /** Cancels the running query if it is {@code id}, and answers the {@link #state}. */
    Json cancel(String id);

    /** Cancels the running query. */
    @Override
    void close();
}
