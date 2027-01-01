package io.fginc.legio.jdbc.server;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.jdbc.server.JdbcOperation.Kind;
import io.fginc.legio.sql.LegioSql;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlDataset;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlRefusedException;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlStep;
import io.fginc.legio.sql.SqlType;
import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.JDBCType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.apache.calcite.avatica.AvaticaParameter;
import org.apache.calcite.avatica.AvaticaSeverity;
import org.apache.calcite.avatica.ColumnMetaData;
import org.apache.calcite.avatica.ConnectionPropertiesImpl;
import org.apache.calcite.avatica.MetaImpl;
import org.apache.calcite.avatica.QueryState;
import org.apache.calcite.avatica.proto.Requests;
import org.apache.calcite.avatica.remote.AvaticaRuntimeException;
import org.apache.calcite.avatica.remote.ProtobufMeta;
import org.apache.calcite.avatica.remote.TypedValue;

/** Avatica gateway for one identity. Only its current catalog is visible to the SQL planner. */
final class ReadMeta extends MetaImpl implements AutoCloseable, ProtobufMeta {
    private static final long SESSION_TIMEOUT = TimeUnit.MINUTES.toNanos(15);
    private static final int MAX_BATCH = 256;
    private static final int MAX_SESSIONS = 64;
    private static final int MAX_STATEMENTS = 64;
    private static final int MAX_METADATA_ROWS = 20_000;

    private final Supplier<Map<String, SqlSchema>> catalog;
    private final LegioSql empty;
    private final LegioNode node;
    private final TableRights rights;
    private final int maxRows;
    private final ReadCursor.Limits limits;
    private final AtomicInteger ids = new AtomicInteger();
    private final Semaphore slots = new Semaphore(16);
    private final Map<String, Session> sessions = new HashMap<>();
    private boolean stopped;

    ReadMeta(LegioNode node, Supplier<Map<String, SqlSchema>> catalog, int maxRows) {
        this(node, catalog, maxRows, Set.of(), Set.of(), ReadCursor.Limits.SERVER);
    }

    ReadMeta(
            LegioNode node,
            Supplier<Map<String, SqlSchema>> catalog,
            int maxRows,
            Set<String> writable,
            Set<String> destructive,
            ReadCursor.Limits limits) {
        this(node, catalog, maxRows, new TableRights.Granted(writable, destructive), limits);
    }

    ReadMeta(
            LegioNode node,
            Supplier<Map<String, SqlSchema>> catalog,
            int maxRows,
            TableRights rights,
            ReadCursor.Limits limits) {
        // MetaImpl's default statement methods assume a backing JDBC connection. We supply our own.
        super(null);
        this.node = node;
        this.rights = rights;
        this.empty = LegioSql.on(Datasets.on(node));
        this.catalog = catalog;
        this.maxRows = maxRows;
        this.limits = limits;
    }

    static AvaticaRuntimeException error(String state, String message) {
        return new AvaticaRuntimeException(message, -1, state, AvaticaSeverity.ERROR);
    }

    private static final class Session {
        final Map<Integer, Query> statements = new HashMap<>();
        long lastAccess = System.nanoTime();
        volatile boolean readOnly;

        void close() {
            statements.values().forEach(Query::close);
        }
    }

    @Override
    public synchronized void openConnection(ConnectionHandle ch, Map<String, String> info) {
        JdbcCall.current().does(Kind.CONNECT);
        if (stopped || ch.id == null || ch.id.isBlank() || ch.id.length() > 128 || sessions.containsKey(ch.id)) {
            throw error("08004", "Invalid or duplicate JDBC connection");
        }
        if (sessions.size() >= MAX_SESSIONS) throw error("08004", "Too many JDBC connections");
        sessions.put(ch.id, new Session());
    }

    private synchronized Session session(String id) {
        var session = sessions.get(id);
        if (session == null) throw error("08003", "JDBC connection is closed");
        session.lastAccess = System.nanoTime();
        return session;
    }

    @Override
    public synchronized void closeConnection(ConnectionHandle ch) {
        var session = sessions.remove(ch.id);
        if (session != null) session.close();
    }

    synchronized boolean unused() {
        return sessions.isEmpty();
    }

    synchronized void purge(long now) {
        sessions.values().removeIf(session -> {
            if (now - session.lastAccess >= SESSION_TIMEOUT) {
                session.close();
                return true;
            }
            for (var q : session.statements.values()) {
                var cursor = q.cursor;
                if (cursor != null && cursor.expired(now)) cursor.close();
            }
            return false;
        });
    }

    @Override
    public synchronized void close() {
        stopped = true;
        sessions.values().forEach(Session::close);
        sessions.clear();
    }

    @Override
    public ConnectionProperties connectionSync(ConnectionHandle ch, ConnectionProperties requested) {
        var owner = session(ch.id);
        if (Boolean.FALSE.equals(requested.isAutoCommit())) throw error("0A000", "Transactions disabled");
        if (requested.isReadOnly() != null) owner.readOnly = requested.isReadOnly();
        return new ConnectionPropertiesImpl(
                true, rights.readOnly() || owner.readOnly, Connection.TRANSACTION_NONE, null, null);
    }

    @Override
    public StatementHandle createStatement(ConnectionHandle ch) {
        return register(ch, session(ch.id), null);
    }

    private synchronized StatementHandle register(ConnectionHandle ch, Session owner, Prepared prepared) {
        if (session(ch.id) != owner) throw error("08003", "JDBC connection was replaced");
        if (owner.statements.size() >= MAX_STATEMENTS) throw error("53000", "Too many JDBC statements");
        int id = ids.incrementAndGet();
        owner.statements.put(id, new Query(prepared));
        return new StatementHandle(ch.id, id, prepared == null ? null : prepared.signature());
    }

    @Override
    public synchronized void closeStatement(StatementHandle h) {
        var owner = sessions.get(h.connectionId);
        if (owner != null) {
            var q = owner.statements.remove(h.id);
            if (q != null) q.close();
        }
    }

    private synchronized Query query(StatementHandle h) {
        var q = session(h.connectionId).statements.get(h.id);
        if (q == null) throw error("07000", "Unknown JDBC statement");
        return q;
    }

    private LegioSql planner(Map<String, SqlSchema> tables) {
        var sql = empty;
        for (var table : tables.entrySet()) {
            String name = table.getKey();
            MapCatalog.Snapshot snapshot = tables instanceof MapCatalog.Snapshot s ? s : null;
            SqlMaps.Managed managed = snapshot == null ? null : snapshot.managed(name);
            if (snapshot != null && snapshot.scalar(name)) {
                sql = sql.withMapEntries(name, table.getValue(), name);
            } else if (managed != null) {
                sql = sql.withMap(name, table.getValue(), name, managed.key());
            } else {
                sql = sql.withMap(name, table.getValue(), name);
            }
        }
        return sql;
    }

    private record Prepared(
            Signature signature,
            JdbcParameters parameters,
            long limit,
            Map<String, Input> inputs,
            SqlMutation mutation) {
        Prepared(Signature signature, JdbcParameters parameters, long limit, Map<String, Input> inputs) {
            this(signature, parameters, limit, inputs, null);
        }
    }

    private SqlMutation mutation(String text) {
        var command = SqlMutation.prepare(text, node, rights);
        if (command != null) checkDestructive(command);
        return command;
    }

    private void checkDestructive(SqlMutation command) {
        if ((command.kind() == StatementType.DROP || command.kind() == StatementType.OTHER_DDL)
                && !rights.destroys(command.name())) {
            throw error("42501", "DROP and TRUNCATE need a separate permission");
        }
    }

    // The rights of a caller that the sign-in recognizes can change after the statement was prepared.
    private void checkPrepared(SqlMutation command) {
        if (!rights.writes(command.name())) throw error("42501", "No write permission for this table");
        checkDestructive(command);
    }

    private static Kind kind(SqlMutation mutation) {
        return switch (mutation.kind()) {
            case CREATE -> Kind.CREATE;
            case ALTER -> Kind.ALTER;
            case DROP -> Kind.DROP;
            case OTHER_DDL -> Kind.TRUNCATE;
            default -> Kind.WRITE;
        };
    }

    private ExecuteResult mutate(StatementHandle h, SqlMutation mutation, List<TypedValue> args) {
        JdbcCall.current().does(kind(mutation), Set.of(mutation.name()));
        if (rights.readOnly() || session(h.connectionId).readOnly) throw error("25006", "Read-only JDBC session");
        checkPrepared(mutation);
        var bound = mutation.parameters().bind(args);
        int count = mutation.apply(node, bound);
        return new ExecuteResult(List.of(MetaResultSet.count(h.connectionId, h.id, count)));
    }

    private static Signature signature(SqlDataset plan, String text, List<AvaticaParameter> parameters) {
        var columns = new ArrayList<ColumnMetaData>();
        for (var c : plan.schema().columns()) columns.add(column(columns.size(), c));
        return Signature.create(columns, text, parameters, CursorFactory.LIST, StatementType.SELECT);
    }

    // Identical column names and types can refer to an entirely different table after DROP/CREATE.
    private record Input(SqlSchema schema, UUID generation, boolean scalar) {
        static Input of(Map<String, SqlSchema> tables, String name) {
            SqlSchema schema = tables.get(name);
            if (tables instanceof MapCatalog.Snapshot snapshot) {
                var definition = snapshot.managed(name);
                return new Input(schema, definition == null ? null : definition.id(), snapshot.scalar(name));
            }
            return new Input(schema, null, false);
        }
    }

    private static Map<String, Input> inputs(SqlDataset plan, Map<String, SqlSchema> tables) {
        var inputs = new HashMap<String, Input>();
        for (var step : plan.plan()) {
            if (step instanceof SqlStep.Read read) inputs.put(read.table(), Input.of(tables, read.table()));
        }
        return Map.copyOf(inputs);
    }

    private static void validate(Map<String, SqlSchema> tables, Map<String, Input> inputs) {
        inputs.forEach((name, expected) -> {
            if (!expected.equals(Input.of(tables, name))) {
                throw error("42000", "JDBC table is unavailable or its definition has changed");
            }
        });
    }

    private static AvaticaRuntimeException refused(SqlRefusedException failure) {
        var where = failure.line().isPresent() ? " at line " + failure.line().getAsInt() : "";
        if (failure.column().isPresent())
            where += ", column " + failure.column().getAsInt();
        return error("42000", "SQL refused" + where + ". Only SELECT on published tables is supported.");
    }

    private static void checkText(String text) {
        if (text == null || text.isBlank() || text.length() > 65536) {
            throw error("42000", "Missing or oversized SQL statement");
        }
    }

    // SQL clients ping the server before reading the catalog. Only these complete,
    // constant expressions can bypass the map planner. They never start a Dataset.
    private record Ping(Object value, SqlType type) {
        private static final Pattern SQL = Pattern.compile("(?i:SELECT)\\s++(1|'keep alive')\\s*+;?");

        static Ping parse(String sql) {
            var match = SQL.matcher(sql.strip());
            if (!match.matches()) return null;
            return match.group(1).equals("1") ? new Ping(1, SqlType.INTEGER) : new Ping("keep alive", SqlType.VARCHAR);
        }

        Signature signature(String sql) {
            return Signature.create(
                    List.of(column(0, new SqlColumn("EXPR$0", type))),
                    sql,
                    List.of(),
                    CursorFactory.LIST,
                    StatementType.SELECT);
        }

        ExecuteResult result(StatementHandle handle, Signature signature, long limit) {
            var frame = limit == 0 ? Frame.EMPTY : new Frame(0, true, List.of(List.of(value)));
            return new ExecuteResult(
                    List.of(MetaResultSet.create(handle.connectionId, handle.id, false, signature, frame)));
        }
    }

    @Override
    public StatementHandle prepare(ConnectionHandle ch, String text, long max) {
        // Each execution counts as an operation. Preparing only counts when refused, since none follows.
        var call = JdbcCall.current();
        call.does(Kind.UNKNOWN);
        var handle = prepared(ch, text, max, call);
        call.touchesNothing();
        return handle;
    }

    private StatementHandle prepared(ConnectionHandle ch, String text, long max, JdbcCall call) {
        var owner = session(ch.id);
        checkText(text);
        call.says(text);
        var ping = Ping.parse(text);
        if (ping != null) {
            return register(
                    ch, owner, new Prepared(ping.signature(text), new JdbcParameters(List.of()), max, Map.of()));
        }
        try {
            var mutation = mutation(text);
            if (mutation != null) {
                var signature = Signature.create(
                        List.of(), text, mutation.parameters().parameters(), CursorFactory.LIST, mutation.kind());
                return register(ch, owner, new Prepared(signature, mutation.parameters(), max, Map.of(), mutation));
            }
            var tables = catalog.get();
            var sql = planner(tables);
            var parameters = JdbcParameters.prepare(text, sql);
            var plan = sql.query(text, parameters.planningValues());
            var signature = signature(plan, text, parameters.parameters());
            return register(ch, owner, new Prepared(signature, parameters, max, inputs(plan, tables)));
        } catch (SqlRefusedException failure) {
            throw refused(failure);
        }
    }

    // Serialize execution and paging per statement. Closing cannot wait on a stalled fetch.
    private final class Query {
        final Prepared prepared;
        volatile ReadCursor cursor;
        volatile boolean closed;
        Map<String, Input> inputs;

        Query(Prepared prepared) {
            this.prepared = prepared;
        }

        void close() {
            closed = true;
            discard();
        }

        void discard() {
            var previous = cursor;
            if (previous != null) previous.close();
        }

        ExecuteResult run(
                StatementHandle h,
                Signature signature,
                SqlDataset plan,
                Map<String, SqlSchema> tables,
                long limit,
                int size) {
            inputs = inputs(plan, tables);
            JdbcCall.current().does(Kind.READ, inputs.keySet());
            Frame frame = Frame.EMPTY;
            if (limit != 0) {
                cursor = new ReadCursor(slots, limits, maxRows, limit);
                try {
                    if (closed) throw error("07000", "Closed JDBC statement");
                    // One more than the server gives: a result too large is an error.
                    long most = limit < 0 ? maxRows + 1L : Math.min(limit, maxRows + 1L);
                    cursor.start(plan.rows(most)::visitWhileAsync);
                    frame = page(0, size);
                } catch (RuntimeException failure) {
                    discard();
                    throw failure;
                }
            }
            return new ExecuteResult(List.of(MetaResultSet.create(h.connectionId, h.id, false, signature, frame)));
        }

        Frame page(long offset, int size) {
            if (cursor == null || closed) throw error("24000", "No active JDBC cursor");
            try {
                var frame = cursor.fetch(offset, size);
                // Recheck the published inputs even when we already buffered their rows.
                validate(catalog.get(), inputs);
                if (frame.done) discard();
                return frame;
            } catch (RuntimeException failure) {
                discard();
                throw failure;
            }
        }
    }

    @Override
    public ExecuteResult prepareAndExecute(
            StatementHandle h, String text, long max, int size, PrepareCallback callback) {
        var call = JdbcCall.current();
        call.does(Kind.UNKNOWN);
        var q = query(h);
        synchronized (q) {
            if (q.prepared != null) throw error("07000", "Cannot replace prepared SQL");
            q.discard();
            checkText(text);
            var ping = Ping.parse(text);
            if (ping != null) {
                call.touchesNothing();
                return ping.result(h, ping.signature(text), max);
            }
            call.says(text);
            try {
                var mutation = mutation(text);
                if (mutation != null) return mutate(h, mutation, List.of());
                var tables = catalog.get();
                var plan = planner(tables).query(text);
                return q.run(h, signature(plan, text, List.of()), plan, tables, max, size);
            } catch (SqlRefusedException failure) {
                throw refused(failure);
            }
        }
    }

    @SuppressWarnings("deprecation")
    @Override
    public ExecuteResult prepareAndExecute(StatementHandle h, String text, long max, PrepareCallback callback) {
        return prepareAndExecute(h, text, max, -1, callback);
    }

    @Override
    public ExecuteResult execute(StatementHandle h, List<TypedValue> args, int size) {
        var call = JdbcCall.current();
        call.does(Kind.UNKNOWN);
        var q = query(h);
        synchronized (q) {
            var prepared = q.prepared;
            if (prepared == null) throw error("07000", "Statement was not prepared");
            if (prepared.mutation() != null) return mutate(h, prepared.mutation(), args);
            q.discard();
            call.does(Kind.READ, prepared.inputs().keySet());
            // Neither SQL nor result metadata supplied in the wire handle are trusted.
            var values = prepared.parameters().bind(args == null ? List.of() : args);
            var ping = Ping.parse(prepared.signature().sql);
            if (ping != null) {
                call.touchesNothing();
                return ping.result(h, prepared.signature(), prepared.limit());
            }
            var tables = catalog.get();
            validate(tables, prepared.inputs());
            try {
                var plan = planner(tables).query(prepared.signature().sql, values);
                return q.run(h, prepared.signature(), plan, tables, prepared.limit(), size);
            } catch (SqlRefusedException failure) {
                throw refused(failure);
            }
        }
    }

    @SuppressWarnings("deprecation")
    @Override
    public ExecuteResult execute(StatementHandle h, List<TypedValue> args, long max) {
        return execute(h, args, -1);
    }

    @Override
    public Frame fetch(StatementHandle h, long offset, int count) {
        var call = JdbcCall.current();
        try {
            var q = query(h);
            synchronized (q) {
                if (q.inputs != null) call.does(Kind.READ, q.inputs.keySet());
                var frame = q.page(offset, count == 0 ? -1 : count);
                // The execution is already reported. Only a page refused or lost says more.
                call.touchesNothing();
                return frame;
            }
        } catch (AvaticaRuntimeException failure) {
            // The client closed or canceled its query: nothing more was read.
            if (List.of("07000", "24000").contains(failure.getSqlState())) call.touchesNothing();
            throw failure;
        }
    }

    private record BoundMutation(SqlMutation mutation, List<Object> arguments) {}

    private void checkBatch(StatementHandle h, int size) {
        if (size > MAX_BATCH) throw error("54000", "JDBC batch exceeds 256 rows");
        if (rights.readOnly() || session(h.connectionId).readOnly) throw error("25006", "Read-only JDBC session");
    }

    private static BoundMutation bindBatch(SqlMutation mutation, List<TypedValue> values) {
        if (mutation == null
                || switch (mutation.kind()) {
                    case INSERT, UPSERT, UPDATE, DELETE -> false;
                    default -> true;
                }) throw error("0A000", "JDBC batches accept only INSERT, UPSERT, UPDATE and DELETE");
        return new BoundMutation(mutation, mutation.parameters().bind(values));
    }

    @Override
    public ExecuteBatchResult prepareAndExecuteBatch(StatementHandle h, List<String> commands) {
        var call = JdbcCall.current();
        call.does(Kind.WRITE);
        var q = query(h);
        synchronized (q) {
            if (q.prepared != null) throw error("07000", "Cannot replace prepared SQL");
            checkBatch(h, commands.size());
            q.discard();
            // Parse the whole list first: mixing DDL or a forbidden table into a batch has no side effects.
            var batch = new ArrayList<BoundMutation>(commands.size());
            for (var command : commands) {
                checkText(command);
                call.cites(command);
                var mutation = mutation(command);
                batch.add(bindBatch(mutation, List.of()));
                call.does(Kind.WRITE, Set.of(mutation.name()));
            }
            return runBatch(h, q, batch);
        }
    }

    @Override
    public ExecuteBatchResult executeBatch(StatementHandle h, List<List<TypedValue>> args) {
        var call = JdbcCall.current();
        call.does(Kind.WRITE);
        var q = query(h);
        synchronized (q) {
            if (q.prepared == null) throw error("07000", "Statement was not prepared");
            var mutation = q.prepared.mutation();
            if (mutation != null) call.does(Kind.WRITE, Set.of(mutation.name()));
            checkBatch(h, args.size());
            if (mutation != null) checkPrepared(mutation);
            var batch = new ArrayList<BoundMutation>(args.size());
            for (var row : args) batch.add(bindBatch(mutation, row));
            return runBatch(h, q, batch);
        }
    }

    // Avatica leaves the prepared batch in wire form. The generic Meta callback otherwise gets null.
    @Override
    public ExecuteBatchResult executeBatchProtobuf(StatementHandle h, List<Requests.UpdateBatch> args) {
        JdbcCall.current().does(Kind.WRITE);
        checkBatch(h, args.size());
        var values = new ArrayList<List<TypedValue>>(args.size());
        for (var row : args) {
            var parameters = new ArrayList<TypedValue>(row.getParameterValuesCount());
            for (var value : row.getParameterValuesList()) {
                if (value.getImplicitlyNull()) throw error("07001", "Unbound batch parameter");
                parameters.add(TypedValue.fromProto(value));
            }
            values.add(parameters);
        }
        return executeBatch(h, values);
    }

    private ExecuteBatchResult runBatch(StatementHandle h, Query q, List<BoundMutation> batch) {
        long[] counts = new long[batch.size()];
        // Each auto-commit completes independently. Stop on the first failure without replaying it.
        int completed = 0;
        try {
            for (var command : batch) {
                if (q.closed) throw error("07000", "Closed JDBC statement");
                if (session(h.connectionId).readOnly) throw error("25006", "Read-only JDBC session");
                counts[completed] = command.mutation().apply(node, command.arguments());
                if (counts[completed++] != 0) JdbcCall.current().changedSome();
            }
            return new ExecuteBatchResult(counts);
        } catch (RuntimeException failure) {
            // Avatica ErrorResponse has no updateCounts. Its bounded marker carries only 0/1
            // counts, never SQL or parameters, for Legio's BatchUpdateException.
            var prefix = new StringBuilder("LEGIO_BATCH_V1[");
            for (int i = 0; i < completed; i++) prefix.append(counts[i]);
            prefix.append("] ");
            if (failure instanceof AvaticaRuntimeException known)
                throw error(known.getSqlState(), prefix + known.getErrorMessage());
            throw error("40003", prefix + "Unknown batch outcome. Check rows before retrying");
        }
    }

    @Override
    public boolean syncResults(StatementHandle h, QueryState state, long offset) {
        throw error("0A000", "JDBC cursors cannot be replayed");
    }

    @Override
    public void commit(ConnectionHandle ch) {
        throw error("0A000", "Transactions disabled");
    }

    @Override
    public void rollback(ConnectionHandle ch) {
        throw error("0A000", "Transactions disabled");
    }

    static int precision(SqlType type) {
        return switch (type.kind()) {
            case BOOLEAN -> 1;
            case INTEGER, DATE -> 10;
            case BIGINT -> 19;
            case DOUBLE -> 15;
            case VARCHAR -> 0;
            case DECIMAL -> type.precision();
        };
    }

    static ColumnMetaData column(int index, SqlColumn c) {
        var t = c.type();
        var rep = switch (t.kind()) {
            case BOOLEAN -> ColumnMetaData.Rep.BOOLEAN;
            // Avatica decodes DATE from the epoch-day integer emitted by ReadCursor.
            case INTEGER, DATE -> ColumnMetaData.Rep.INTEGER;
            case BIGINT -> ColumnMetaData.Rep.LONG;
            case DOUBLE -> ColumnMetaData.Rep.DOUBLE;
            case VARCHAR -> ColumnMetaData.Rep.STRING;
            case DECIMAL -> ColumnMetaData.Rep.NUMBER;
        };
        var name = t.kind().name();
        var type = ColumnMetaData.scalar(JDBCType.valueOf(name).getVendorTypeNumber(), name, rep);
        return new ColumnMetaData(
                index,
                false,
                true,
                true,
                false,
                DatabaseMetaData.columnNullable,
                signed(t),
                Math.max(32, precision(t) + 2),
                c.name(),
                c.name(),
                null,
                precision(t),
                t.scale(),
                null,
                null,
                type,
                true,
                false,
                false,
                type.columnClassName());
    }

    private MetaResultSet metadata(ConnectionHandle ch, Class<?> type, List<Object> records) {
        session(ch.id);
        var fields = List.of(type.getFields());
        var names = fields.stream().map(Field::getName).toList();
        var rows = collect(CursorFactory.record(type, fields, names), records, new ArrayList<>());
        return metadataFrame(ch, type, new ArrayList<>(rows));
    }

    private MetaResultSet metadataFrame(ConnectionHandle ch, Class<?> type, List<Object> rows) {
        var sig =
                Signature.create(fieldMetaData(type).columns, "", List.of(), CursorFactory.LIST, StatementType.SELECT);
        return MetaResultSet.create(ch.id, ids.incrementAndGet(), true, sig, new Frame(0, true, rows));
    }

    static boolean signed(SqlType type) {
        return switch (type.kind()) {
            case INTEGER, BIGINT, DOUBLE, DECIMAL -> true;
            default -> false;
        };
    }

    // JDBC search patterns with an escaped literal, '_' for one character and '%' for any sequence.
    // Retry only from the last percent sign, avoiding recursive regex backtracking.
    private static boolean matches(String name, Pat pat) {
        if (pat == null || pat.s == null) return true;
        String pattern = pat.s;
        if (pattern.length() > 1024) throw error("54000", "Metadata pattern is too long");
        int i = 0, p = 0, retry = -1, start = 0;
        while (i < name.length()) {
            if (p < pattern.length()) {
                char c = pattern.charAt(p++);
                if (c == '%') {
                    retry = p;
                    start = i;
                    continue;
                }
                boolean any = c == '_';
                if (c == '\\' && p < pattern.length()) c = pattern.charAt(p++);
                if (any || Character.toLowerCase(c) == Character.toLowerCase(name.charAt(i))) {
                    i++;
                    continue;
                }
            }
            if (retry == -1) return false;
            p = retry;
            i = ++start;
        }
        while (p < pattern.length() && pattern.charAt(p) == '%') p++;
        return p == pattern.length();
    }

    @Override
    public MetaResultSet getTableTypes(ConnectionHandle ch) {
        return metadata(ch, MetaTableType.class, List.of(new MetaTableType("TABLE")));
    }

    @Override
    public MetaResultSet getCatalogs(ConnectionHandle ch) {
        return metadata(ch, MetaCatalog.class, List.of());
    }

    @Override
    public MetaResultSet getSchemas(ConnectionHandle ch, String cat, Pat schema) {
        return metadata(ch, MetaSchema.class, List.of());
    }

    @Override
    public MetaResultSet getTypeInfo(ConnectionHandle ch) {
        List<Object> rows = new ArrayList<>();
        for (var type : List.of(
                SqlType.BIGINT,
                SqlType.decimal(SqlType.MAX_PRECISION, 0),
                SqlType.INTEGER,
                SqlType.DOUBLE,
                SqlType.VARCHAR,
                SqlType.BOOLEAN,
                SqlType.DATE)) {
            String name = type.kind().name();
            String quote = type.equals(SqlType.VARCHAR) || type.equals(SqlType.DATE) ? "'" : null;
            rows.add(new MetaTypeInfo(
                    name,
                    JDBCType.valueOf(name).getVendorTypeNumber(),
                    precision(type),
                    quote,
                    quote,
                    (short) DatabaseMetaData.typeNullable,
                    type.equals(SqlType.VARCHAR),
                    (short) DatabaseMetaData.typeSearchable,
                    false,
                    false,
                    false,
                    (short) 0,
                    (short) (type.kind() == SqlType.Kind.DECIMAL ? SqlType.MAX_PRECISION : 0),
                    signed(type) ? 10 : 0));
        }
        return metadata(ch, MetaTypeInfo.class, rows);
    }

    private static void addMetadata(List<Object> rows, Object item) {
        if (rows.size() >= MAX_METADATA_ROWS) throw error("54000", "Narrow the JDBC metadata search");
        rows.add(item);
    }

    @Override
    public MetaResultSet getPrimaryKeys(ConnectionHandle ch, String cat, String schema, String table) {
        JdbcCall.current().does(Kind.METADATA);
        session(ch.id);
        List<Object> rows = new ArrayList<>();
        if ((cat == null || cat.isEmpty()) && (schema == null || schema.isEmpty()) && table != null) {
            // Resolve the exact, case-insensitive name inside this identity's catalog first.
            // Unlike getColumns the JDBC table argument here is not a pattern.
            if (catalog.get() instanceof MapCatalog.Snapshot snapshot) {
                for (String visible : snapshot.keySet()) {
                    if (!visible.equalsIgnoreCase(table)) continue;
                    var definition = snapshot.managed(visible);
                    if (definition != null)
                        rows.add(Arrays.asList(null, null, visible, definition.key(), (short) 1, null));
                }
            }
        }
        // MetaPrimaryKey's constructor is package-private. Use its standard column
        // descriptors and send the single, unnamed primary key as a LIST frame.
        return metadataFrame(ch, MetaPrimaryKey.class, rows);
    }

    @Override
    public MetaResultSet getTables(ConnectionHandle ch, String cat, Pat schema, Pat table, List<String> types) {
        JdbcCall.current().does(Kind.METADATA);
        session(ch.id);
        List<Object> rows = new ArrayList<>();
        // Avatica 1.28 lacks a primary key RPC. Only the Legio driver's reserved
        // metadata request uses a literal table argument and a key-shaped response.
        if ("__legio.jdbc".equals(cat) && List.of("PRIMARY_KEYS_V1").equals(types)) {
            return getPrimaryKeys(ch, null, null, table == null ? null : table.s);
        }
        if ((cat == null || cat.isEmpty()) && matches("", schema) && (types == null || types.contains("TABLE"))) {
            for (String name : new TreeMap<>(catalog.get()).keySet()) {
                if (matches(name, table)) addMetadata(rows, new MetaTable(null, null, name, "TABLE"));
            }
        }
        return metadata(ch, MetaTable.class, rows);
    }

    @Override
    public MetaResultSet getColumns(ConnectionHandle ch, String cat, Pat schema, Pat table, Pat col) {
        JdbcCall.current().does(Kind.METADATA);
        session(ch.id);
        List<Object> rows = new ArrayList<>();
        if ((cat == null || cat.isEmpty()) && matches("", schema)) {
            var current = catalog.get();
            new TreeMap<>(current).forEach((name, definition) -> {
                if (!matches(name, table)) return;
                SqlMaps.Managed managed =
                        current instanceof MapCatalog.Snapshot snapshot ? snapshot.managed(name) : null;
                int position = 0;
                for (var c : definition.columns()) {
                    position++;
                    if (!matches(c.name(), col)) continue;
                    var t = c.type();
                    boolean required = managed != null && managed.required().contains(c.name());
                    int size =
                            managed == null ? precision(t) : managed.lengths().getOrDefault(c.name(), precision(t));
                    String kind = t.kind().name();
                    addMetadata(
                            rows,
                            new MetaColumn(
                                    null,
                                    null,
                                    name,
                                    c.name(),
                                    JDBCType.valueOf(kind).getVendorTypeNumber(),
                                    kind,
                                    size,
                                    t.scale(),
                                    10,
                                    required ? DatabaseMetaData.columnNoNulls : DatabaseMetaData.columnNullable,
                                    null,
                                    position,
                                    required ? "NO" : "YES",
                                    "NO",
                                    "NO"));
                }
            });
        }
        return metadata(ch, MetaColumn.class, rows);
    }
}
