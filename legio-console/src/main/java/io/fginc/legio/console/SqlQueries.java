package io.fginc.legio.console;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MapInfo;
import io.fginc.legio.dataset.api.DatasetDiagnostics;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.reports.Json;
import io.fginc.legio.sql.LegioSql;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlDataset;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlStep;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.LoggerFactory;

/** SQL Studio on {@link LegioSql}: one query at a time, whose first rows are kept until the next one. */
final class SqlQueries implements SqlStudio {

    static final int MAX_ROWS = 200;
    /** Of the rows as the page receives them: escaped, in UTF-8. */
    static final int MAX_BYTES = 1 << 20;

    static final Duration TIMEOUT = Duration.ofSeconds(30);

    /** Most bytes of a table copied for {@link Joins#COPY}: each member holds the copy on its heap. */
    static final long COPY_BYTES = 64L << 20;

    /**
     * What may be a table of the query. The planner decides: a name found in a text or a comment only opens a table
     * for nothing.
     */
    private static final Pattern TABLE = Pattern.compile(
            "\\b(?:FROM|JOIN)\\s+(?:\"(?<quoted>(?:[^\"]|\"\")+)\"|(?<plain>[\\p{L}_][\\p{L}\\p{N}_$]*))",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern MISSING = Pattern.compile(
            "(?:ClassNotFoundException|NoClassDefFoundError): io[./]fginc[./]legio[./](?:sql|dataset[./]parquet)[./]");

    private static final String SCHEME = "legio:/";
    /** Starts the location of a map, its name after it. */
    private static final String MAP = "map:";

    private static final String JDBC = JdbcTables.SCHEME;

    private final LegioNode legio;
    private final ParquetTables tables;
    private final SqlMaps maps;
    private final JdbcTables databases;
    private final Executor timeout;
    private final SqlDownloads downloads;
    /** The last query, null before the first. */
    private Query last;
    /** The query {@link #runs} are of. */
    private String compared;
    /** The last run of {@link #compared} for each choice. */
    private final Map<Joins, Run> runs = new EnumMap<>(Joins.class);

    SqlQueries(LegioNode legio, JdbcTables databases) {
        this(legio, databases, ParquetTables.MAX_LOOKUPS, TIMEOUT, SqlDownloads.MAX_BYTES);
    }

    SqlQueries(LegioNode legio, JdbcTables databases, int maxLookups, Duration timeout, long maxDownload) {
        this(
                legio,
                databases,
                maxLookups,
                CompletableFuture.delayedExecutor(timeout.toMillis(), TimeUnit.MILLISECONDS),
                maxDownload);
    }

    SqlQueries(LegioNode legio, JdbcTables databases, int maxLookups, Executor timeout, long maxDownload) {
        this.legio = legio;
        this.tables = new ParquetTables(legio, maxLookups);
        this.maps = SqlMaps.of(legio);
        this.databases = databases;
        this.timeout = timeout;
        this.downloads = new SqlDownloads(legio, maxDownload);
    }

    // --- tables -------------------------------------------------------------------------------

    @Override
    public Json tables() throws IOException {
        ParquetTables.Found found = tables.find();
        Json json = new Json().object().name("tables").array();
        for (ParquetTables.Table table : found.tables()) {
            json.object()
                    .field("name", table.name())
                    .field("path", table.path())
                    .field("files", table.files())
                    .end();
        }
        for (String map : maps.all().keySet()) {
            json.object()
                    .field("name", map)
                    .field("path", MAP + map)
                    .field("kind", "map")
                    .end();
        }
        boolean complete = found.complete();
        List<String> errors = new ArrayList<>();
        for (JdbcTables.Listing listing : databases.refresh()) {
            complete &= listing.complete();
            if (listing.error() != null) errors.add(listing.error());
            for (JdbcTables.Table table : listing.tables()) {
                json.object()
                        .field("name", table.name())
                        .field("path", table.location())
                        .field("kind", "jdbc")
                        .field("database", table.database())
                        .end();
            }
        }
        json.end();
        if (!errors.isEmpty()) list(json, "errors", errors);
        return json.field("complete", complete).end();
    }

    @Override
    public Json table(String path) throws IOException {
        if (path.startsWith(MAP)) return map(path);
        if (path.startsWith(JDBC)) {
            JdbcTables.Table table = databases.table(path);
            if (table == null) throw new NoSuchFileException(path);
            Json json = new Json().object().field("path", path).field("kind", "jdbc");
            return columns(json, JdbcTables.columns(table))
                    .field("database", table.database())
                    .end();
        }
        ParquetTables.Described table = tables.describe(path);
        Json json = columns(new Json().object().field("path", path), table.columns())
                .field("files", table.files())
                .field("checked", table.checked())
                .field("rows", table.rows());
        if (table.different() != null) json.field("different", table.different());
        return json.end();
    }

    private static Json columns(Json json, List<ParquetTables.Column> columns) {
        json.name("columns").array();
        for (ParquetTables.Column column : columns) {
            json.object().field("name", column.name());
            if (column.type() != null) json.field("type", column.type().toString());
            else json.field("unsupported", column.stored());
            json.end();
        }
        return json.end();
    }

    private Json map(String location) throws IOException {
        String map = location.substring(MAP.length());
        SqlSchema schema = maps.schema(map).orElseThrow(() -> new NoSuchFileException(location));
        Json json = new Json()
                .object()
                .field("path", location)
                .field("kind", "map")
                .name("columns")
                .array();
        for (SqlColumn column : schema.columns()) {
            json.object()
                    .field("name", column.name())
                    .field("type", column.type().toString())
                    .end();
        }
        long rows = legio.clusterInfo().join().maps().stream()
                .filter(m -> m.name().equals(map))
                .mapToLong(MapInfo::entries)
                .sum();
        return json.end().field("rows", rows).end();
    }

    /** @param ignored the columns queries cannot read, with their type */
    private record Catalog(LegioSql sql, List<String> ignored) {}

    /** The tables {@code sql} names, each under the name it uses. */
    private Catalog catalog(String sql) throws IOException {
        LegioSql catalog = LegioSql.on(Datasets.on(legio));
        Set<String> ignored = new LinkedHashSet<>();
        Set<String> seen = new HashSet<>();
        List<ParquetTables.Table> files = null;
        Map<String, SqlSchema> declared = null;
        Matcher matcher = TABLE.matcher(sql);
        while (matcher.find()) {
            String quoted = matcher.group("quoted");
            String name = quoted == null ? matcher.group("plain") : quoted.replace("\"\"", "\"");
            boolean location = name.startsWith(MAP) || name.startsWith(JDBC) || name.contains("/");
            // The case of a location matters: withTable refuses two that differ only by it.
            if (!seen.add(location ? name : name.toLowerCase(Locale.ROOT))) continue;
            if (declared == null) declared = maps.all();
            String path;
            boolean url = SqlDownloads.isUrl(name);
            if (url) {
                path = downloads.fetch(name);
            } else if (name.startsWith(MAP) || name.startsWith(JDBC)) {
                path = name;
            } else if (location) {
                path = io.fginc.legio.reports.FileReports.normalize(
                        name.startsWith(SCHEME) ? name.substring(SCHEME.length()) : name);
            } else {
                if (files == null) files = tables.find().tables();
                List<String> locations = new ArrayList<>();
                for (ParquetTables.Table table : files) {
                    if (table.name().equalsIgnoreCase(name)) locations.add(SCHEME + table.path());
                }
                for (String map : declared.keySet()) {
                    if (map.equalsIgnoreCase(name)) locations.add(MAP + map);
                }
                named(databases.known(), name, locations);
                if (locations.isEmpty()) {
                    List<JdbcTables.Listing> now = databases.refresh();
                    named(now, name, locations);
                    for (JdbcTables.Listing listing : now) {
                        if (locations.isEmpty() && listing.error() != null) {
                            throw new IllegalArgumentException("Table " + name + " not found. " + listing.error());
                        }
                    }
                }
                if (locations.isEmpty()) continue; // the planner says so, with the position
                if (locations.size() > 1) {
                    throw new IllegalArgumentException("Several tables are named " + name + ": write \""
                            + String.join("\" or \"", locations) + "\"");
                }
                path = locations.getFirst();
                if (path.startsWith(SCHEME)) path = path.substring(SCHEME.length());
            }
            if (path.startsWith(MAP)) {
                String map = path.substring(MAP.length());
                SqlSchema schema = declared.get(map);
                if (schema == null) {
                    throw new IllegalArgumentException(
                            "The columns of map '" + map + "' are not declared: the application does it with SqlMaps");
                }
                Optional<String> key = maps.managed(map)
                        .filter(table -> table.schema().equals(schema))
                        .map(SqlMaps.Managed::key);
                catalog = key.isPresent()
                        ? catalog.withMap(name, schema, map, key.get())
                        : catalog.withMap(name, schema, map);
                continue;
            }
            if (path.startsWith(JDBC)) {
                JdbcTables.Table table = databases.table(path);
                // Without the name: it may be a whole JDBC URL.
                if (table == null) throw new IllegalArgumentException("No database of the settings has this table");
                SqlSchema schema = schema(path, JdbcTables.columns(table), ignored);
                catalog = catalog.withTable(name, schema, table.source());
                continue;
            }
            ParquetTables.Described table;
            try {
                table = tables.describe(path);
            } catch (NoSuchFileException e) {
                throw new IllegalArgumentException("No Parquet file in " + SCHEME + path);
            } catch (IllegalArgumentException e) {
                if (!url || e.getCause() == null) throw e;
                throw new IllegalArgumentException(
                        "The file at this URL is not readable as Parquet: "
                                + e.getCause().getMessage(),
                        e);
            }
            SqlSchema schema = schema(SCHEME + path, table.columns(), ignored);
            // By row group: several members share one large file.
            catalog = catalog.withTable(
                    name, schema, ParquetSource.of(table.location()).byRowGroup());
        }
        return new Catalog(catalog, List.copyOf(ignored));
    }

    private static void named(List<JdbcTables.Listing> listings, String name, List<String> locations) {
        for (JdbcTables.Listing listing : listings) {
            for (JdbcTables.Table table : listing.tables()) {
                if (table.name().equalsIgnoreCase(name)) locations.add(table.location());
            }
        }
    }

    /** The columns queries can read; the others go to {@code ignored}. */
    private static SqlSchema schema(String location, List<ParquetTables.Column> all, Set<String> ignored) {
        List<SqlColumn> columns = all.stream()
                .filter(c -> c.type() != null)
                .map(c -> new SqlColumn(c.name(), c.type()))
                .toList();
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("No column of " + location + " has a supported type");
        }
        for (ParquetTables.Column column : all) {
            if (column.type() == null) ignored.add(column.name() + " (" + column.stored() + ")");
        }
        return new SqlSchema(columns);
    }

    // --- queries ------------------------------------------------------------------------------

    @Override
    public Json explain(String sql, Joins joins) throws IOException {
        Catalog catalog = catalog(sql);
        SqlDataset result = joining(catalog.sql(), joins).query(sql);
        Json json = new Json().object().name("steps").array();
        for (SqlStep step : result.plan()) step(json.object(), step).end();
        json.end();
        if (!catalog.ignored().isEmpty()) list(json, "ignored", catalog.ignored());
        return json.field("requested", joins.name())
                .field("plan", result.rows().explain())
                .end();
    }

    private static LegioSql joining(LegioSql sql, Joins joins) {
        return switch (joins) {
            case AUTO -> sql;
            case COPY -> sql.withBroadcastLimit(COPY_BYTES);
            case REDISTRIBUTE -> sql.withBroadcastLimit(0);
        };
    }

    private static Json step(Json json, SqlStep step) {
        switch (step) {
            case SqlStep.Read read -> {
                json.field("kind", "read").field("table", read.table()).field("name", read.name());
                list(json, "columns", read.columns());
                list(json, "pushed", read.pushed());
                list(json, "remaining", read.remaining());
            }
            case SqlStep.Filter filter -> list(json.field("kind", "filter"), "conditions", filter.conditions());
            case SqlStep.Join join -> {
                json.field("kind", "join")
                        .field("type", join.type().name())
                        .field("strategy", join.strategy().name());
                list(json, "left", join.left());
                list(json, "right", join.right());
                list(json, "equalities", join.equalities());
                list(json, "conditions", join.conditions());
            }
            case SqlStep.Group group -> {
                list(json.field("kind", "group"), "keys", group.keys());
                list(json, "aggregates", group.aggregates());
            }
            case SqlStep.GroupFilter having -> list(json.field("kind", "having"), "conditions", having.conditions());
            case SqlStep.Result result -> {
                json.field("kind", "result").name("columns").array();
                for (SqlStep.ResultColumn column : result.columns()) {
                    json.object()
                            .field("name", column.name())
                            .field("expression", column.expression())
                            .end();
                }
                json.end();
            }
        }
        if (step.stage().isPresent()) json.field("stage", step.stage().getAsInt());
        return json;
    }

    private static void list(Json json, String name, List<String> values) {
        json.name(name).array();
        for (String value : values) json.value(value);
        json.end();
    }

    @Override
    public Json run(String sql, Joins joins) {
        Query query = new Query(joins);
        synchronized (this) {
            if (last != null && last.running()) throw new IllegalStateException("A query is already running");
            last = query;
        }
        // Planning reads files and may download some: the page follows it as a part of the query.
        query.prepare(Thread.ofPlatform().daemon().name("legio-console-sql").unstarted(() -> {
            try {
                Catalog catalog = catalog(sql);
                query.ignore(catalog.ignored());
                SqlDataset result = joining(catalog.sql(), joins).query(sql);
                List<SqlStep.Join> joined = result.plan().stream()
                        .filter(SqlStep.Join.class::isInstance)
                        .map(SqlStep.Join.class::cast)
                        .toList();
                query.describe(result.schema().columns(), joined);
                long started = System.nanoTime();
                // One more than the page shows: it says that there are others.
                query.start(result.rows(MAX_ROWS + 1).visitWhileTracked(query::add), timeout, job -> {
                    long millis = Duration.ofNanos(System.nanoTime() - started).toMillis();
                    // Reads the cluster: not on the thread that ends the job.
                    Thread.ofPlatform()
                            .daemon()
                            .name("legio-console-sql-measure")
                            .start(() -> query.compare(compare(sql, measure(job, joins, joined, millis))));
                });
            } catch (IOException | RuntimeException e) {
                query.end("failed", message(e));
            }
        }));
        return query.json();
    }

    /**
     * What a run did.
     *
     * @param millis    from the start of its job to its last row, a copy given up included
     * @param used      how each join of the plan ran, null when it is not known
     * @param abandoned whether a table was too large once read, so that the query ran again without any copy
     * @param written   bytes written to be exchanged, a copy given up included, -1 when not measured
     * @param received  bytes members fetched from others, likewise
     */
    record Run(
            Joins requested,
            long millis,
            List<SqlStep.JoinStrategy> used,
            boolean abandoned,
            long written,
            long received) {}

    private Run measure(String action, Joins requested, List<SqlStep.Join> joins, long millis) {
        List<SqlStep.JoinStrategy> planned =
                joins.stream().map(SqlStep.Join::strategy).toList();
        List<DatasetDiagnostics> attempts = List.of();
        try {
            attempts = Datasets.on(legio).jobDiagnostics().stream()
                    .filter(d -> d.job().actionId().equals(action))
                    .toList();
        } catch (RuntimeException e) {
            // The rows are there: the page says that the rest was not measured.
            LoggerFactory.getLogger(SqlQueries.class).warn("The measures of job {} cannot be read", action, e);
        }
        return measured(action, requested, planned, millis, attempts);
    }

    /** @param attempts what the cluster recorded of the jobs of {@code action}, in any order; empty when it is lost */
    static Run measured(
            String action,
            Joins requested,
            List<SqlStep.JoinStrategy> planned,
            long millis,
            List<DatasetDiagnostics> attempts) {
        List<SqlStep.JoinStrategy> shuffled =
                planned.stream().map(s -> SqlStep.JoinStrategy.REDISTRIBUTE).toList();
        DatasetDiagnostics last = attempts.stream()
                .filter(d -> d.job().status() == DatasetJob.Status.SUCCEEDED)
                .findFirst()
                .orElse(null);
        if (last == null) return new Run(requested, millis, planned.equals(shuffled) ? planned : null, false, -1, -1);
        // Nothing is cached here: a job only runs again without its copies, all of them.
        boolean abandoned = !last.job().id().equals(action);
        long written = 0;
        long received = 0;
        boolean measured = !abandoned || attempts.size() > 1;
        for (DatasetDiagnostics attempt : attempts) {
            for (DatasetJob.Stage stage : attempt.job().stages()) {
                DatasetDiagnostics.Stage detail = attempt.stages().get(stage.id());
                if (detail != null && detail.shuffleBytes() >= 0 && detail.receivedBytes() >= 0) {
                    written += detail.shuffleBytes();
                    received += detail.receivedBytes();
                } else if (attempt == last && stage.tasks() > 0) {
                    measured = false; // the stages after a copy given up never ran
                }
            }
        }
        return new Run(
                requested,
                millis,
                abandoned ? shuffled : planned,
                abandoned,
                measured ? written : -1,
                measured ? received : -1);
    }

    /** The last run of {@code sql} for each choice, {@code run} included. */
    private synchronized List<Run> compare(String sql, Run run) {
        if (!sql.equals(compared)) runs.clear();
        compared = sql;
        runs.put(run.requested(), run);
        return List.copyOf(runs.values());
    }

    @Override
    public Json state() {
        Query query = last();
        return query == null ? new Json().object().field("state", "none").end() : query.json();
    }

    @Override
    public Json cancel(String id) {
        Query query = last();
        if (query != null && query.id.equals(id)) query.stop("cancelled");
        return state();
    }

    @Override
    public void close() {
        Query query = last();
        if (query != null) query.stop("cancelled");
        downloads.close();
    }

    private synchronized Query last() {
        return last;
    }

    /** The message of the first cause: the others only say which task met it. */
    static String message(Throwable error) {
        if (error instanceof IllegalArgumentException) return error.getMessage(); // written for the user
        Throwable cause = error;
        while (cause.getCause() != null && cause.getCause() != cause) cause = cause.getCause();
        // The failure of another member may come as text only.
        if (MISSING.matcher(cause.toString()).find()) {
            return "A member of the cluster has no legio-sql: update every server, add it to the"
                    + " applications that run Dataset, then restart them";
        }
        if (JdbcTables.missingDriver(cause)) {
            return "A member of the cluster has no JDBC driver for this database: add it to every server and"
                    + " application that runs Dataset, then restart them";
        }
        return cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
    }

    private static final class Query {
        final String id = UUID.randomUUID().toString();
        private final Joins requested;
        private final long started = System.nanoTime();
        private long millis;
        private String state = "running";
        private String error;
        private DatasetJob.Handle<Boolean> job;
        /** Plans the query; null once its job runs. */
        private Thread planner;

        private List<String> ignored = List.of();
        private List<SqlColumn> columns = List.of();
        private List<SqlStep.Join> joins = List.of();
        private List<Run> runs = List.of();
        /** The rows are all here: only the measures are awaited. */
        private boolean computed;

        private final List<List<Object>> rows = new ArrayList<>();
        private int bytes;
        private boolean truncated;

        Query(Joins requested) {
            this.requested = requested;
        }

        synchronized boolean running() {
            return state.equals("running");
        }

        synchronized void prepare(Thread thread) {
            planner = thread;
            thread.start();
        }

        synchronized void describe(List<SqlColumn> result, List<SqlStep.Join> joined) {
            columns = result;
            joins = joined;
        }

        /** Ends a query with joins, done. */
        synchronized void compare(List<Run> all) {
            runs = all;
            end("done", null);
        }

        /** Whether the query is still to end, its joins measured first. */
        private synchronized boolean measured() {
            computed = running() && !joins.isEmpty();
            return computed;
        }

        synchronized void ignore(List<String> columns) {
            ignored = columns;
        }

        /** @param measure given the id of the job once it is done, when the query has joins: it calls {@link #compare} */
        void start(DatasetJob.Handle<Boolean> handle, Executor timeout, Consumer<String> measure) {
            boolean stopped;
            synchronized (this) {
                job = handle;
                planner = null;
                stopped = !running(); // cancelled while it was planned
            }
            if (stopped) {
                handle.result().cancel(true);
                return;
            }
            handle.result().whenComplete((all, failure) -> {
                Throwable cause =
                        failure instanceof CompletionException e && e.getCause() != null ? e.getCause() : failure;
                if (failure == null && measured()) measure.accept(handle.id());
                else if (failure == null) end("done", null);
                else if (cause instanceof CancellationException) end("cancelled", null);
                else end("failed", message(failure));
            });
            timeout.execute(() -> stop("timeout"));
        }

        /** Keeps a row; false once there are enough. */
        synchronized boolean add(Row row) {
            if (!running()) return false;
            long size = 2; // the brackets, then a comma after each value or the row
            for (Object value : row.values()) {
                String json = Json.quote(value == null ? null : text(value));
                size += 1 + json.getBytes(StandardCharsets.UTF_8).length;
            }
            if (rows.size() == MAX_ROWS || size > MAX_BYTES - bytes) {
                truncated = true;
                return false;
            }
            bytes += (int) size;
            rows.add(row.values());
            return true;
        }

        void stop(String reason) {
            DatasetJob.Handle<Boolean> running;
            synchronized (this) {
                if (!running() || computed) return;
                end(reason, null);
                running = job;
                if (planner != null) planner.interrupt();
            }
            if (running != null) running.result().cancel(true);
        }

        /** The first end counts. */
        synchronized void end(String reason, String message) {
            if (!running()) return;
            state = reason;
            error = message;
            millis = elapsed();
            if (!reason.equals("done")) rows.clear();
        }

        private long elapsed() {
            return Duration.ofNanos(System.nanoTime() - started).toMillis();
        }

        synchronized Json json() {
            Json json = new Json()
                    .object()
                    .field("id", id)
                    .field("state", state)
                    .field("requested", requested.name())
                    .field("millis", running() ? elapsed() : millis);
            if (job != null) json.field("job", job.id());
            if (error != null) json.field("error", error);
            if (!ignored.isEmpty()) {
                list(json, "ignored", ignored);
            }
            if (!state.equals("done")) return json.end();
            if (!joins.isEmpty()) compared(json);
            json.name("columns").array();
            for (SqlColumn column : columns) {
                json.object()
                        .field("name", column.name())
                        .field("type", column.type().toString())
                        .end();
            }
            json.end().name("rows").array();
            for (List<Object> row : rows) {
                json.array();
                for (Object value : row) json.value(value == null ? null : text(value));
                json.end();
            }
            return json.end().field("truncated", truncated).end();
        }

        private void compared(Json json) {
            Run mine = runs.stream()
                    .filter(r -> r.requested() == requested)
                    .findFirst()
                    .orElseThrow();
            json.name("joins").array();
            for (int i = 0; i < joins.size(); i++) {
                SqlStep.Join join = joins.get(i);
                list(json.object(), "left", join.left());
                list(json, "right", join.right());
                json.field("planned", join.strategy().name());
                if (mine.used() != null) json.field("used", mine.used().get(i).name());
                json.end();
            }
            json.end().name("runs").array();
            for (Run run : runs) {
                json.object().field("requested", run.requested().name()).field("millis", run.millis());
                if (run.used() != null) {
                    list(json, "used", run.used().stream().map(Enum::name).toList());
                }
                json.field("abandoned", run.abandoned());
                if (run.written() >= 0) json.field("writtenBytes", run.written());
                if (run.received() >= 0) json.field("receivedBytes", run.received());
                json.end();
            }
            json.end();
        }

        /** Text, because a number of the page's language keeps 15 digits. */
        private static String text(Object value) {
            return value instanceof BigDecimal decimal ? decimal.toPlainString() : value.toString();
        }
    }
}
