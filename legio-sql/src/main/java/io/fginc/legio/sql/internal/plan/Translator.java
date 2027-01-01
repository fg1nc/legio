package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.dataset.api.BroadcastLimit;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.jdbc.JdbcSource;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlRefusedException;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlStep;
import io.fginc.legio.sql.SqlStep.JoinStrategy;
import io.fginc.legio.sql.SqlStep.JoinType;
import io.fginc.legio.sql.SqlType;
import io.fginc.legio.sql.internal.exec.Aggregate.Function;
import io.fginc.legio.sql.internal.exec.Aggregation;
import io.fginc.legio.sql.internal.exec.CheckedParquet;
import io.fginc.legio.sql.internal.exec.Expr;
import io.fginc.legio.sql.internal.exec.GroupKey;
import io.fginc.legio.sql.internal.exec.JoinKey;
import io.fginc.legio.sql.internal.exec.JoinRow;
import io.fginc.legio.sql.internal.exec.MapReader;
import io.fginc.legio.sql.internal.exec.Matches;
import io.fginc.legio.sql.internal.exec.Projection;
import io.fginc.legio.sql.internal.exec.RowReader;
import io.fginc.legio.sql.internal.exec.RowWriter;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.stream.Stream;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.util.ImmutableBitSet;

/**
 * Turns a relational plan into dataset operations, one node at a time from the tables up. Between operations a row
 * is an array with one value per field of its node, {@code null} for the fields nothing above uses: indexes never
 * change on the way.
 *
 * <p>Each operation comes with the {@link SqlStep} that describes it, made where the operation is chosen.
 */
final class Translator {

    /** The size of a row that is sent, and of a list in it, besides its values. */
    private static final int ROW_BYTES = 16;

    private final Datasets datasets;
    private final long broadcastLimit;
    /** The rows of the tables whose files say how many they have, before any condition. */
    private final Map<TableScan, Long> rowCounts = new IdentityHashMap<>();
    /** What the query calls its tables, in the order it names them. */
    private final List<String> tableNames;
    /** Whether the stage of each step is known: see {@link #numbered}. */
    private boolean numbered;
    /** How many of the tables are translated. */
    private int scanned;

    /** @param broadcastLimit most bytes of a side of a join copied to every member, 0 for never */
    Translator(Datasets datasets, long broadcastLimit, List<String> tableNames) {
        this.datasets = datasets;
        this.broadcastLimit = broadcastLimit;
        this.tableNames = List.copyOf(tableNames);
    }

    /**
     * What a node gives.
     *
     * @param fields  what each value of a row is, in the terms of the query
     * @param tables  the tables below the node, by their names in the query
     * @param steps   how the rows are computed, the last step last
     * @param grouped whether a row is a group
     * @param stage   the stage that computes the rows, empty unless the plan is {@link #numbered}
     */
    private record Part(
            Dataset<Object[]> rows,
            List<Text> fields,
            List<String> tables,
            List<SqlStep> steps,
            boolean grouped,
            OptionalInt stage) {

        /** The rows that pass {@code conditions}. */
        Part matching(List<RexNode> conditions) {
            Expr condition = Joins.all(conditions);
            if (condition == null) {
                return this;
            }
            List<String> texts = Text.conditions(condition, fields);
            SqlStep step = grouped ? new SqlStep.GroupFilter(texts, stage) : new SqlStep.Filter(texts, stage);
            return new Part(rows.filter(new Matches(condition)), fields, tables, and(step), grouped, stage);
        }

        List<SqlStep> and(SqlStep step) {
            return Stream.concat(steps.stream(), Stream.of(step)).toList();
        }
    }

    /** The rows of {@code plan}, its fields named as in {@code schema}, and how they are computed. */
    SqlPlanner.Result result(RelNode plan, SqlSchema schema) {
        List<String> names = schema.columns().stream().map(SqlColumn::name).toList();
        numbered = numbered(plan);
        Part part = translate(plan, ImmutableBitSet.range(names.size()), List.of());
        List<SqlStep.ResultColumn> columns = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            columns.add(
                    new SqlStep.ResultColumn(names.get(i), part.fields().get(i).sql()));
        }
        return new SqlPlanner.Result(
                schema,
                part.rows().map(new RowWriter(names)),
                part.and(new SqlStep.Result(columns, part.stage())),
                stoppable(plan));
    }

    /**
     * Whether the rows that follow the first ones can be left out without hiding a failure: nothing {@code plan}
     * computes fails on some values. A grouping reads all its rows before the first group anyway.
     */
    private static boolean stoppable(RelNode plan) {
        return switch (plan) {
            case LogicalProject project ->
                project.getProjects().stream().map(Expressions::translate).allMatch(Joins::safe)
                        && stoppable(project.getInput());
            case LogicalFilter filter ->
                Joins.safe(Expressions.translate(filter.getCondition())) && stoppable(filter.getInput());
            case LogicalJoin join ->
                Joins.safe(Expressions.translate(join.getCondition()))
                        && stoppable(join.getLeft())
                        && stoppable(join.getRight());
            case TableScan scan -> true;
            default -> false;
        };
    }

    /**
     * @param used  the fields of {@code node} the nodes above read
     * @param where conditions on the fields of {@code node}, true for each row returned
     */
    private Part translate(RelNode node, ImmutableBitSet used, List<RexNode> where) {
        return switch (node) {
            case LogicalProject project -> {
                List<Expr> expressions = project.getProjects().stream()
                        .map(Expressions::translate)
                        .toList();
                Part input = translate(project.getInput(), Joins.bits(project.getProjects()), List.of());
                List<Text> fields = expressions.stream()
                        .map(e -> Text.of(e, input.fields()))
                        .toList();
                yield new Part(
                                input.rows().map(new Projection(expressions)),
                                fields,
                                input.tables(),
                                input.steps(),
                                input.grouped(),
                                input.stage())
                        .matching(where);
            }
            case LogicalFilter filter -> {
                List<RexNode> conditions = new ArrayList<>(RelOptUtil.conjunctions(filter.getCondition()));
                conditions.addAll(where);
                yield translate(filter.getInput(), used, conditions);
            }
            case LogicalJoin join -> join(join, used, where);
            case LogicalAggregate aggregate -> aggregate(aggregate).matching(where);
            case TableScan scan -> scan(scan, used.union(Joins.bits(where)), Joins.all(where));
            default ->
                throw new SqlRefusedException("Unsupported SQL: " + node.getRelTypeName() + ". " + Syntax.SUPPORTED);
        };
    }

    private Part join(LogicalJoin node, ImmutableBitSet used, List<RexNode> where) {
        Joins join = new Joins(node, where);
        ImmutableBitSet needed = used.union(Joins.bits(join.pairs)).union(Joins.bits(join.after));
        // The rows of the first side that have the same key are held in memory; a preserved side alone comes first.
        boolean swapped = join.right.preserved && !join.left.preserved;
        Joins.Side one = swapped ? join.right : join.left;
        Joins.Side other = swapped ? join.left : join.right;
        Part left = side(node.getLeft(), join.left, needed);
        Part right = side(node.getRight(), join.right, needed);
        Dataset<Object[]> firsts = (swapped ? right : left).rows();
        Dataset<Object[]> seconds = (swapped ? left : right).rows();
        JoinStrategy copyFirst = swapped ? JoinStrategy.COPY_RIGHT : JoinStrategy.COPY_LEFT;
        JoinStrategy copySecond = swapped ? JoinStrategy.COPY_LEFT : JoinStrategy.COPY_RIGHT;
        JoinStrategy strategy = JoinStrategy.REDISTRIBUTE;
        JoinKey firstKey = new JoinKey(one.keys, one.preserved ? Joins.all(one.on) : null, 0);
        JoinKey secondKey = new JoinKey(other.keys, other.preserved ? Joins.all(other.on) : null, 1);
        JoinRow.Sent firstSent = new JoinRow.Sent(one.own(needed));
        JoinRow.Sent secondSent = new JoinRow.Sent(other.own(needed));
        JoinRow row = new JoinRow(
                node.getRowType().getFieldCount(),
                List.copyOf(needed.intersect(one.fields).asList()),
                List.copyOf(needed.intersect(other.fields).asList()));
        // A preserved side is never copied: no task knows which of its rows matched nowhere.
        long secondBytes = other.preserved ? Long.MAX_VALUE : bytes(node, other, needed);
        long firstBytes = one.preserved || other.preserved ? Long.MAX_VALUE : bytes(node, one, needed);
        BroadcastLimit limit = broadcastLimit == 0 || Math.min(firstBytes, secondBytes) > broadcastLimit
                ? null
                : BroadcastLimit.bytes(broadcastLimit).withFallback(true);
        Partitioning partitioning = Partitioning.hash(Math.max(1, Math.max(firsts.partitions(), seconds.partitions())));
        Expr pairs = Joins.all(join.pairs);
        Dataset<Object[]> rows;
        if (one.preserved && pairs != null) {
            // A row without a match is known once all its pairs are tested, so both sides of a key come together.
            rows = firsts.map(new JoinRow.Marked(0, firstKey, firstSent))
                    .union(seconds.map(new JoinRow.Marked(1, secondKey, secondSent)))
                    .toKeyed(new JoinRow.MarkedKey(), new JoinRow.MarkedRow())
                    .groupByKey(partitioning)
                    .entries()
                    .flatMap(new JoinRow.Matching(row, pairs, other.preserved));
        } else {
            KeyedDataset<List<Object>, List<Object>> first = firsts.toKeyed(firstKey, firstSent);
            KeyedDataset<List<Object>, List<Object>> second = seconds.toKeyed(secondKey, secondSent);
            if (other.preserved) {
                rows = first.fullJoin(second, partitioning).entries().map(new JoinRow.OfPair<>(row));
            } else if (one.preserved) {
                second = second.filter(new JoinKey.Matchable<>());
                strategy = limit == null ? strategy : copySecond;
                rows = (limit == null ? first.leftJoin(second, partitioning) : first.broadcastLeftJoin(second, limit))
                        .entries()
                        .map(new JoinRow.OfPair<>(row));
            } else {
                first = first.filter(new JoinKey.Matchable<>());
                second = second.filter(new JoinKey.Matchable<>());
                if (limit != null && firstBytes < secondBytes) {
                    strategy = copyFirst;
                    rows = second.broadcastJoin(first, limit)
                            .entries()
                            .map(new JoinRow.OfPair<>(new JoinRow(row.width(), row.second(), row.first())));
                } else {
                    strategy = limit == null ? strategy : copySecond;
                    rows = (limit == null ? first.join(second, partitioning) : first.broadcastJoin(second, limit))
                            .entries()
                            .map(new JoinRow.OfPair<>(row));
                }
                rows = pairs == null ? rows : rows.filter(new Matches(pairs));
            }
        }
        List<Text> fields = concat(left.fields(), right.fields());
        SqlStep step = new SqlStep.Join(
                switch (node.getJoinType()) {
                    case INNER -> JoinType.INNER;
                    case LEFT -> JoinType.LEFT;
                    case RIGHT -> JoinType.RIGHT;
                    case FULL -> JoinType.FULL;
                    default -> throw new SqlRefusedException("Unsupported SQL: " + node.getJoinType() + " JOIN");
                },
                left.tables(),
                right.tables(),
                equalities(join, left, right),
                conditions(join, left, right, pairs, fields),
                strategy,
                OptionalInt.empty());
        return new Part(
                        rows,
                        fields,
                        concat(left.tables(), right.tables()),
                        concat(concat(left.steps(), right.steps()), List.of(step)),
                        false,
                        OptionalInt.empty())
                .matching(join.after);
    }

    /**
     * Whether the stages of {@code plan} follow each other, each reading the one before. Those of a join depend on how
     * the dataset engine orders its sides, and a group of all the rows has a stage more, for the state of no row.
     */
    private static boolean numbered(RelNode plan) {
        return switch (plan) {
            case LogicalJoin join -> false;
            case LogicalAggregate aggregate when aggregate.getGroupSet().isEmpty() -> false;
            default -> plan.getInputs().stream().allMatch(Translator::numbered);
        };
    }

    private static <T> List<T> concat(List<T> first, List<T> second) {
        return Stream.concat(first.stream(), second.stream()).toList();
    }

    private static List<String> equalities(Joins join, Part left, Part right) {
        List<String> equalities = new ArrayList<>();
        for (int i = 0; i < join.left.keys.size(); i++) {
            JoinKey.Part a = join.left.keys.get(i);
            JoinKey.Part b = join.right.keys.get(i);
            equalities.add(Text.equality(a.value(), left.fields(), b.value(), right.fields()));
        }
        return equalities;
    }

    /** What the join tests besides the equalities: a side whose rows are all kept is not filtered before. */
    private static List<String> conditions(Joins join, Part left, Part right, Expr pairs, List<Text> fields) {
        List<String> conditions = new ArrayList<>();
        if (join.left.preserved) {
            conditions.addAll(Text.conditions(Joins.all(join.left.on), left.fields()));
        }
        if (join.right.preserved) {
            conditions.addAll(Text.conditions(Joins.all(join.right.on), right.fields()));
        }
        conditions.addAll(Text.conditions(pairs, fields));
        return conditions;
    }

    /**
     * About how many bytes the join sends of {@code side}, {@link Long#MAX_VALUE} when nothing says. More than it does
     * when a condition drops rows, less when its texts are long.
     */
    private long bytes(LogicalJoin join, Joins.Side side, ImmutableBitSet needed) {
        long count = rows(side.offset == 0 ? join.getLeft() : join.getRight());
        if (count < 0) {
            return Long.MAX_VALUE;
        }
        long width = ROW_BYTES;
        for (JoinKey.Part part : side.keys) {
            width += bytes(part.as(), 38);
        }
        List<RelDataTypeField> fields = join.getRowType().getFieldList();
        for (int field : needed.intersect(side.fields)) {
            SqlType type = Types.fromCalcite(fields.get(field).getType());
            width += type == null ? 1 : bytes(type.kind(), type.precision());
        }
        return count > Long.MAX_VALUE / width ? Long.MAX_VALUE : count * width;
    }

    /** The bytes of a value once serialized: the most it takes, but for a text. */
    private static int bytes(SqlType.Kind kind, int precision) {
        return switch (kind) {
            case BOOLEAN -> 1;
            case INTEGER, DATE -> 8;
            case BIGINT, DOUBLE -> 12;
            case DECIMAL -> 8 + precision / 2;
            case VARCHAR -> 40;
        };
    }

    /** The rows of {@code node}, already translated, or more; -1 when nothing says. */
    private long rows(RelNode node) {
        return switch (node) {
            case LogicalProject project -> rows(project.getInput());
            case LogicalFilter filter -> rows(filter.getInput());
            case TableScan scan -> rowCounts.getOrDefault(scan, -1L);
            default -> -1;
        };
    }

    private Part side(RelNode input, Joins.Side side, ImmutableBitSet needed) {
        List<RexNode> where = new ArrayList<>(side.where);
        ImmutableBitSet read = ImmutableBitSet.of(side.own(needed)).union(side.read);
        if (side.preserved) {
            read = read.union(Joins.bits(side.on));
        } else {
            where.addAll(side.on);
        }
        return translate(input, read, where);
    }

    private Part aggregate(LogicalAggregate node) {
        if (node.getGroupType() != Aggregate.Group.SIMPLE) {
            throw new SqlRefusedException("Unsupported SQL: several groupings. " + Syntax.SUPPORTED);
        }
        List<RelDataTypeField> fields = node.getInput().getRowType().getFieldList();
        List<GroupKey.Part> key = new ArrayList<>();
        ImmutableBitSet read = node.getGroupSet();
        for (int field : node.getGroupSet()) {
            key.add(new GroupKey.Part(field, type(fields.get(field).getType())));
        }
        List<io.fginc.legio.sql.internal.exec.Aggregate> aggregates = new ArrayList<>();
        for (AggregateCall call : node.getAggCallList()) {
            aggregates.add(aggregate(call, fields));
            read = read.union(ImmutableBitSet.of(call.getArgList()));
        }
        Aggregation aggregation = new Aggregation(aggregates);
        Part input = translate(node.getInput(), read, List.of());
        Dataset<Object[]> rows = input.rows();
        List<Text> keys = node.getGroupSet().asList().stream()
                .map(field -> input.fields().get(field))
                .toList();
        List<Text> values = node.getAggCallList().stream()
                .map(call -> call(call, input.fields()))
                .toList();
        // The members first aggregate their own rows, in the stage that gives the input.
        OptionalInt stage = input.stage().isEmpty()
                ? OptionalInt.empty()
                : OptionalInt.of(input.stage().getAsInt() + 1);
        SqlStep step = new SqlStep.Group(
                keys.stream().map(Text::sql).toList(),
                values.stream().map(Text::sql).toList(),
                stage);
        Aggregation.OfRow state = new Aggregation.OfRow(aggregates);
        Aggregation.Result result = new Aggregation.Result(aggregates);
        Dataset<Object[]> groups;
        if (key.isEmpty()) {
            // One group even without any row, so one more state, of no row.
            groups = datasets.<List<Object>>fromCollection(List.of(aggregation.none()), 1)
                    .union(rows.map(state))
                    .toKeyed(new GroupKey.All(), new GroupKey.State())
                    .reduceByKey(aggregation, Partitioning.hash(1))
                    .entries()
                    .map(result);
        } else {
            groups = rows.toKeyed(new GroupKey(key), state)
                    .reduceByKey(aggregation)
                    .entries()
                    .map(result);
        }
        return new Part(groups, concat(keys, values), input.tables(), input.and(step), true, stage);
    }

    private static Text call(AggregateCall call, List<Text> fields) {
        List<Integer> arguments = call.getArgList();
        return Text.atom(call.getAggregation().getKind().name() + "("
                + (arguments.isEmpty() ? "*" : fields.get(arguments.getFirst())) + ")");
    }

    private static io.fginc.legio.sql.internal.exec.Aggregate aggregate(
            AggregateCall call, List<RelDataTypeField> fields) {
        List<Integer> arguments = call.getArgList();
        Function function = switch (call.getAggregation().getKind()) {
            case COUNT -> Function.COUNT;
            case SUM -> Function.SUM;
            case AVG -> Function.AVG;
            case MIN -> Function.MIN;
            case MAX -> Function.MAX;
            default -> null;
        };
        boolean plain = !call.isDistinct()
                && !call.isApproximate()
                && !call.ignoreNulls()
                && !call.hasFilter()
                && call.distinctKeys == null
                && call.getCollation().getFieldCollations().isEmpty()
                && arguments.size() <= 1
                && (function == Function.COUNT || arguments.size() == 1);
        if (function == null || !plain) {
            throw new SqlRefusedException("Unsupported SQL: " + call + ". " + Syntax.SUPPORTED);
        }
        int field = arguments.isEmpty() ? -1 : arguments.getFirst();
        SqlType argument = field < 0 ? SqlType.BOOLEAN : type(fields.get(field).getType());
        return new io.fginc.legio.sql.internal.exec.Aggregate(function, field, argument.kind(), type(call.getType()));
    }

    private static SqlType type(RelDataType type) {
        SqlType known = Types.fromCalcite(type);
        if (known == null) {
            throw new SqlRefusedException("Unsupported SQL: grouping or aggregating a bare NULL");
        }
        return known;
    }

    private static String[] names(Table table, ImmutableBitSet used) {
        return used.asList().stream()
                .map(i -> table.schema().columns().get(i).name())
                .toArray(String[]::new);
    }

    /**
     * The rows of a table that pass {@code condition}.
     *
     * @param used      the columns the query reads, the only ones asked of a Parquet file or a database
     * @param condition {@code null} for all the rows; the source may use it to skip some
     */
    private Part scan(TableScan scan, ImmutableBitSet used, Expr condition) {
        Table table = Objects.requireNonNull(scan.getTable().unwrap(SqlPlanner.Declared.class)).table;
        RowReader reader = new RowReader(table.name(), table.schema().columns(), List.copyOf(used.asList()));
        // Tables are met from left to right, as the query names them.
        String name = tableNames.get(scanned++);
        List<SqlColumn> columns = table.schema().columns();
        List<Text> fields = columns.stream()
                .map(c -> (tableNames.size() == 1 ? "" : Text.name(name) + ".") + Text.name(c.name()))
                .map(Text::atom)
                .toList();
        List<String> pushed = new ArrayList<>();
        List<String> remaining = new ArrayList<>();
        Dataset<Object[]> read = switch (table.origin()) {
            case Table.MapEntries(String map) -> {
                MapKeys keys = MapKeys.ofEntries(condition, columns.getFirst().type());
                yield entries(map, keys, condition, fields, pushed, remaining)
                        .entries()
                        .map(new MapReader.Entries(reader));
            }
            case Table.MapValues(String map, String key) -> {
                int column = columns.stream().map(SqlColumn::name).toList().indexOf(key);
                MapKeys keys = column < 0
                        ? null
                        : MapKeys.ofRows(condition, column, columns.get(column).type());
                yield entries(map, keys, condition, fields, pushed, remaining)
                        .values()
                        .map(new MapReader(reader));
            }
            case Table.Source(DataSource<Row, ?> source) -> {
                DataSource<Row, ?> checked = source;
                if (source instanceof ParquetSource parquet) {
                    datasets.requireLocal(parquet.localRequirements());
                    CheckedParquet files = ParquetCheck.check(table, parquet);
                    rowCounts.put(scan, files.rows());
                    checked = files.columns(names(table, used));
                } else if (source instanceof JdbcSource database) {
                    checked = database.columns(names(table, used));
                }
                boolean exact = source instanceof ParquetSource || source instanceof JdbcSource;
                Dataset<Row> rows = datasets.read(checked);
                for (Expr part : Text.parts(condition)) {
                    Optional<Pushdown.Offered> offered = Pushdown.offered(part, columns, exact);
                    boolean whole = false;
                    if (offered.isPresent() && checked.accepts(offered.get().filter())) {
                        Filter filter = offered.get().filter();
                        rows = rows.where(filter);
                        whole = offered.get().whole();
                        pushed.add(Text.of(whole ? part : Pushdown.expression(filter, columns), fields)
                                .sql());
                    }
                    if (!whole) {
                        remaining.add(Text.of(part, fields).sql());
                    }
                }
                yield rows.map(reader);
            }
        };
        OptionalInt stage = numbered ? OptionalInt.of(0) : OptionalInt.empty();
        SqlStep step = new SqlStep.Read(table.name(), name, List.of(names(table, used)), pushed, remaining, stage);
        // Tested whatever the source did: it may give rows that fail.
        Dataset<Object[]> rows = condition == null ? read : read.filter(new Matches(condition));
        return new Part(rows, fields, List.of(name), List.of(step), false, stage);
    }

    /** The entries of {@code map}, those of {@code keys} only unless it is null, and which conditions chose them. */
    private KeyedDataset<Object, Object> entries(
            String map,
            MapKeys keys,
            Expr condition,
            List<Text> fields,
            List<String> pushed,
            List<String> remaining) {
        for (Expr part : Text.parts(condition)) {
            (keys != null && part == keys.condition() ? pushed : remaining)
                    .add(Text.of(part, fields).sql());
        }
        return keys == null ? datasets.fromMap(map) : datasets.fromMap(map, keys.keys());
    }
}
