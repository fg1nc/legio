package io.fginc.legio.workflow.yaml;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.workflow.yaml.internal.Checked;
import io.fginc.legio.workflow.yaml.internal.Column;
import io.fginc.legio.workflow.yaml.internal.CsvFolder;
import io.fginc.legio.workflow.yaml.internal.Database;
import io.fginc.legio.workflow.yaml.internal.Expr;
import io.fginc.legio.workflow.yaml.internal.Folder;
import io.fginc.legio.workflow.yaml.internal.JdbcRows;
import io.fginc.legio.workflow.yaml.internal.JdbcTables;
import io.fginc.legio.workflow.yaml.internal.Join;
import io.fginc.legio.workflow.yaml.internal.Lookup;
import io.fginc.legio.workflow.yaml.internal.MapEntries;
import io.fginc.legio.workflow.yaml.internal.Match;
import io.fginc.legio.workflow.yaml.internal.ParquetFolder;
import io.fginc.legio.workflow.yaml.internal.Plan;
import io.fginc.legio.workflow.yaml.internal.Total;
import io.fginc.legio.workflow.yaml.internal.Type;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/// The ready-made steps, by the `type` a file gives.
enum Component {
    CSV_READER("CsvReader") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            String path = path(settings, "path");
            char delimiter = settings.character("delimiter", ',');
            boolean header = settings.flag("header", true);
            boolean multiline = settings.flag("multiline", false);
            var columns = declared(settings);
            return Shape.single(columns, false, plan -> new Plan.Csv(path, delimiter, header, multiline, columns));
        }
    },

    PARQUET_READER("ParquetReader") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            String path = path(settings, "path");
            var columns = declared(settings);
            return Shape.single(columns, false, plan -> new Plan.Parquet(path, columns));
        }
    },

    JDBC_READER("JdbcReader") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var database = database(settings);
            String table = sqlName(settings, "table");
            var columns = declared(settings);
            var ranges = settings.has("ranges") ? ranges(settings.under("ranges")) : null;
            return Shape.single(columns, false, plan -> new Plan.Jdbc(database, table, columns, ranges));
        }

        private static JdbcRows.Ranges ranges(Settings settings) {
            String column = sqlName(settings, "column");
            long from = settings.number("from", Long.MIN_VALUE, Long.MAX_VALUE - 1);
            long to = settings.number("to", from + 1, Long.MAX_VALUE);
            int parts = (int) settings.number("parts", 1, 1_000);
            settings.requireAllRead();
            return new JdbcRows.Ranges(column, from, to, parts);
        }
    },

    MAP_READER("MapReader") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            return Shape.map(map(settings), declared(settings));
        }
    },

    ROW_FILTER("RowFilter", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var condition = condition(settings, "filter", settings.raw("filter"), input, values);
            var ports = new LinkedHashMap<String, List<Column>>();
            ports.put(ON, input);
            ports.put(OFF, input);
            return new Shape(
                    ports,
                    false,
                    (port, plans) -> new Plan.Where(plans.getFirst(), condition, port.equals(ON)),
                    null,
                    null);
        }
    },

    SELECT("Select", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var result = new Columns();
            for (int i : columns(settings, "columns", input)) result.add(input.get(i), field(input, i));
            return result.shape(settings, "columns");
        }
    },

    DROP("Drop", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var dropped = columns(settings, "columns", input);
            var result = new Columns();
            for (int i = 0; i < input.size(); i++) if (!dropped.contains(i)) result.add(input.get(i), field(input, i));
            return result.shape(settings, "columns");
        }
    },

    RENAME("Rename", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var renames = settings.under("renames");
            renames.names().forEach(name -> column(renames, name, name, input));
            requireSome(settings, "renames", renames);
            var result = new Columns();
            for (int i = 0; i < input.size(); i++) {
                var column = input.get(i);
                String name = renames.names().contains(column.name()) ? renames.text(column.name()) : column.name();
                result.add(new Column(name, column.type()), field(input, i));
            }
            return result.shape(settings, "renames");
        }
    },

    APPLY("Apply", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var formulas = settings.under("columns");
            requireSome(settings, "columns", formulas);
            var computed = new LinkedHashMap<String, Expr>();
            for (String name : formulas.names()) {
                String text = formulas.raw(name);
                try {
                    computed.put(name, Formula.value(text, input, values));
                } catch (IllegalArgumentException wrong) {
                    throw formulas.wrong(
                            name, "in '" + text + "', " + sibling(wrong.getMessage(), formulas.names(), input));
                }
            }
            return Columns.replaced(input, computed).shape(settings, "columns");
        }

        /// A formula sees the columns the step reads, not those computed next to it.
        private static String sibling(String message, Set<String> computed, List<Column> input) {
            for (String name : computed) {
                if (!message.startsWith("unknown column '" + name + "'")) continue;
                return "'" + name + "' is computed by this same step: use it in another Apply, after this one";
            }
            return message;
        }
    },

    CAST("Cast", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var types = settings.under("columns");
            requireSome(settings, "columns", types);
            boolean lenient = settings.flag("nullOnFail", false);
            var converted = new LinkedHashMap<String, Expr>();
            for (String name : types.names()) {
                int place = column(types, name, name, input);
                var from = input.get(place).type();
                var to = type(types, name);
                if (!Expr.Cast.converts(from, to)) {
                    throw types.wrong(name, "'" + name + "' is a " + from + ", which cannot become a " + to);
                }
                converted.put(name, new Expr.Cast(field(input, place), name, to, lenient));
            }
            return Columns.replaced(input, converted).shape(settings, "columns");
        }
    },

    FILL("Fill", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var fills = settings.under("columns");
            requireSome(settings, "columns", fills);
            var filled = new LinkedHashMap<String, Expr>();
            for (String name : fills.names()) {
                int place = column(fills, name, name, input);
                var type = input.get(place).type();
                String text = fills.text(name);
                try {
                    var value = new Expr.Constant(type, (Serializable) type.parse(text));
                    filled.put(name, new Expr.Filled(field(input, place), value));
                } catch (RuntimeException wrong) {
                    throw fills.wrong(name, "'" + name + "' is a " + type + ", and '" + text + "' is not");
                }
            }
            return Columns.replaced(input, filled).shape(settings, "columns");
        }
    },

    DISTINCT("Distinct", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var keys = settings.has("keyColumns")
                    ? columns(settings, "keyColumns", input)
                    : IntStream.range(0, input.size()).boxed().toList();
            var names = input.stream().map(Column::name).toList();
            return Shape.single(input, true, plan -> new Plan.Unique(plan, keys, names));
        }
    },

    CHECK("Check", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var filled = settings.has("notNull") ? columns(settings, "notNull", input) : List.<Integer>of();
            var unique = settings.has("unique") ? columns(settings, "unique", input) : List.<Integer>of();
            String text = settings.has("condition") ? settings.raw("condition") : null;
            var condition = text == null ? null : condition(settings, "condition", text, input, values);
            if (settings.has("rows") && !settings.nested("rows")) {
                throw settings.wrong("rows", "'rows' must give bounds, such as { least: 1, most: 100 }");
            }
            var count = settings.has("rows") ? count(settings.under("rows")) : null;
            if (filled.isEmpty() && unique.isEmpty() && condition == null && count == null) {
                throw settings.wrong("", "no rule: give at least one of notNull, unique, condition and rows");
            }
            var names = input.stream().map(Column::name).toList();
            // Kept, so that the steps that read it start only once every row is right.
            return Shape.single(input, true, plan -> new Checked(plan, names, filled, unique, condition, text, count));
        }

        private static Checked.Count count(Settings settings) {
            boolean most = settings.has("most");
            if (!settings.has("least") && !most) {
                throw settings.wrong("", "'rows' is empty: give 'least', 'most' or both");
            }
            long least = settings.has("least") ? settings.number("least", 0, Long.MAX_VALUE) : 0;
            var count =
                    new Checked.Count(least, most ? settings.number("most", least, Long.MAX_VALUE) : Long.MAX_VALUE);
            settings.requireAllRead();
            return count;
        }
    },

    AGGREGATE("Aggregate", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var result = new ArrayList<Column>();
            var keys = new ArrayList<Integer>();
            for (String name : settings.list("groupBy")) {
                keys.add(column(settings, "groupBy", name, input));
                result.add(input.get(keys.getLast()));
            }
            if (keys.isEmpty()) throw settings.wrong("groupBy", "'groupBy' is empty: name at least one column");
            var totals = new ArrayList<Total>();
            var agg = settings.under("agg");
            for (String name : agg.names()) {
                boolean nested = agg.nested(name);
                var one = nested ? agg.under(name) : agg;
                int column = column(one, nested ? "column" : name, nested ? one.text("column") : name, input);
                String function = one.raw(nested ? "aggregate" : name);
                if (nested) one.requireAllRead();
                var type = input.get(column).type();
                var total = Total.Function.named(function);
                if (total == null) {
                    throw agg.wrong(
                            name, "unknown aggregate '" + function + "'. Expected one of: " + Total.Function.names());
                }
                if (total.result(type) == null) {
                    throw agg.wrong(
                            name,
                            "'" + total + "' takes numbers, and '"
                                    + input.get(column).name() + "' is a " + type);
                }
                totals.add(new Total(total, column, type));
                result.add(new Column(name, total.result(type)));
            }
            if (totals.isEmpty()) throw settings.wrong("agg", "'agg' is empty: name at least one column");
            var names = new HashSet<String>();
            for (var column : result) {
                if (names.add(column.name())) continue;
                throw settings.wrong(
                        "agg",
                        "two columns are named '" + column.name() + "': write " + column.name() + "_total: { column: "
                                + column.name() + ", aggregate: sum }");
            }
            var columns = result.stream().map(Column::name).toList();
            return Shape.single(result, true, plan -> new Plan.Grouped(plan, keys, totals, columns));
        }
    },

    JOIN("Join", "left", "right") {
        @Override
        Shape shape(List<Input> inputs, Settings settings, Values values) {
            var kind = Join.Kind.INNER;
            if (settings.has("joinType")) {
                String name = settings.raw("joinType");
                kind = Join.Kind.named(name);
                if (kind == null) {
                    throw settings.wrong(
                            "joinType",
                            "unknown join '" + name + "'. Expected one of: " + String.join(", ", Join.Kind.names()));
                }
            }
            var keys = settings.list("keyColumns");
            var match = match(inputs, settings, keys, kind.keepsColumns() ? null : List.of());
            var type = kind;
            return Shape.of(match.columns(), plans -> new Join(plans.get(0), plans.get(1), type, match.match()));
        }
    },

    LOOKUP("Lookup", "from", "lookup") {
        @Override
        Shape shape(List<Input> inputs, Settings settings, Values values) {
            var keys = settings.list("keyColumns");
            var match = match(inputs, settings, keys, settings.has("take") ? settings.list("take") : null);
            return Shape.of(match.columns(), plans -> new Lookup(plans.get(0), plans.get(1), match.match()));
        }
    },

    UNION("Union", "from") {
        @Override
        List<Source> sources(Settings settings) {
            var names = settings.list("from");
            if (names.size() < 2) throw settings.wrong("from", "name at least two steps to put together");
            for (String name : names) {
                if (names.indexOf(name) == names.lastIndexOf(name)) continue;
                throw settings.wrong("from", "'" + name + "' is given twice");
            }
            return names.stream().map(name -> new Source("from", name)).toList();
        }

        @Override
        Shape shape(List<Input> inputs, Settings settings, Values values) {
            var first = inputs.getFirst();
            var columns = first.columns().stream().map(Column::name).toList();
            var orders = new ArrayList<List<Expr>>();
            for (var input : inputs) {
                var order = new ArrayList<Expr>();
                for (var column : first.columns()) {
                    int place = place(settings, "from", column.name(), input);
                    requireSameType(
                            settings, "from", column, first, input.columns().get(place), input);
                    order.add(field(input.columns(), place));
                }
                for (var column : input.columns()) {
                    if (columns.contains(column.name())) continue;
                    throw settings.wrong(
                            "from",
                            "'" + input.name() + "' has a column '" + column.name() + "' that '" + first.name()
                                    + "' does not have: remove it before with Drop");
                }
                orders.add(order);
            }
            return Shape.of(first.columns(), plans -> {
                var same = new ArrayList<Plan>();
                for (int i = 0; i < plans.size(); i++) {
                    boolean ordered = inputs.get(i).columns().equals(first.columns());
                    same.add(ordered ? plans.get(i) : new Plan.Each(plans.get(i), orders.get(i), columns));
                }
                return new Plan.All(same);
            });
        }
    },

    CSV_WRITER("CsvWriter", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            String target = CsvFolder.target(
                    path(settings, "folder"),
                    settings.character("delimiter", ','),
                    settings.flag("header", true),
                    settings.flag("overwrite", false));
            return Shape.writer(CsvFolder.NAME, target, Plan.Plain::new);
        }
    },

    PARQUET_WRITER("ParquetWriter", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var digits = new LinkedHashMap<String, Integer>();
            for (var column : input) if (column.type() == Type.DECIMAL) digits.put(column.name(), DIGITS);
            if (settings.has("decimals")) {
                var given = settings.under("decimals");
                for (String name : given.names()) {
                    int place = column(given, name, name, input);
                    if (!digits.containsKey(name)) {
                        throw given.wrong(
                                name,
                                "'" + name + "' is a " + input.get(place).type() + ", only a decimal takes a number"
                                        + " of digits");
                    }
                    digits.put(name, (int) given.number(name, 0, MAX_DIGITS));
                }
            }
            String target =
                    ParquetFolder.target(path(settings, "folder"), settings.flag("overwrite", false), input, digits);
            if (target.length() > MAX_TARGET) {
                throw settings.wrong(
                        "folder", "the names of the columns are too long together: keep fewer, or rename some");
            }
            return Shape.writer(ParquetFolder.NAME, target, plan -> plan);
        }
    },

    JDBC_WRITER("JdbcWriter", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            String target = JdbcTables.target(database(settings), sqlName(settings, "table"));
            for (var column : input) {
                if (Database.isSqlName(column.name()) && !column.name().contains(".")) continue;
                throw settings.wrong(
                        "table",
                        "the column '" + column.name() + "' cannot be written: change its name before with Rename, to"
                                + " letters without accents, digits and '_'");
            }
            return Shape.writer(JdbcTables.NAME, target, plan -> plan);
        }
    },

    MAP_WRITER("MapWriter", "from") {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            String map = map(settings);
            String key = settings.text("key");
            int place = column(settings, "key", key, input);
            var type = input.get(place).type();
            if (type != Type.STRING && type != Type.LONG && type != Type.DATE) {
                throw settings.wrong(
                        "key",
                        "'" + key + "' is a " + type + ", and a key is a string, a long or a date: change it before"
                                + " with Cast");
            }
            String target = MapEntries.target(map, key);
            if (target.length() > MAX_TARGET)
                throw settings.wrong("map", "the names of the map and the key are too long");
            return Shape.writer(MapEntries.NAME, target, plan -> new Plan.Keyed(plan, place, key), map);
        }
    };

    /// Digits after the point of a decimal column in a Parquet file, unless the step says otherwise.
    private static final int DIGITS = 10;

    private static final int MAX_DIGITS = 30;
    /// The most a workflow accepts.
    private static final int MAX_TARGET = 4_000;

    private static final int MAX_MAP = 1_000;

    static final String ON = "filter_on";
    static final String OFF = "filter_off";

    private static final Map<String, Component> BY_TYPE =
            Arrays.stream(values()).collect(Collectors.toMap(component -> component.type, component -> component));

    private final String type;
    /// Settings that each name a step to read.
    private final List<String> inputs;

    Component(String type, String... inputs) {
        this.type = type;
        this.inputs = List.of(inputs);
    }

    static Component named(String type) {
        return BY_TYPE.get(type);
    }

    static List<String> types() {
        return Arrays.stream(values()).map(component -> component.type).toList();
    }

    boolean reads() {
        return !inputs.isEmpty();
    }

    /// What a setting names to read: a step, or one of its outputs.
    record Source(String setting, String name) {}

    /// The rows to read, in the order that [#shape(List, Settings, Values)] expects.
    List<Source> sources(Settings settings) {
        return inputs.stream().map(name -> new Source(name, settings.raw(name))).toList();
    }

    /// Columns of what a step reads.
    ///
    /// @param name as the file gives it
    record Input(String name, List<Column> columns) {}

    /// Checks the settings of a step.
    ///
    /// @param inputs one for each of the [#sources]
    /// @throws WorkflowFileException if a setting is wrong
    Shape shape(List<Input> inputs, Settings settings, Values values) {
        return shape(
                settings, values, inputs.isEmpty() ? null : inputs.getFirst().columns());
    }

    /// The same for a step that reads one other at most.
    ///
    /// @param input columns of the rows it reads, or null
    Shape shape(Settings settings, Values values, List<Column> input) {
        throw new UnsupportedOperationException(type);
    }

    /// Where a step writes, for [io.fginc.legio.workflow.Workflow.Builder#export].
    record Target(String destination, String target) {}

    interface Planner {
        /// @param port one of those of the [Shape]
        /// @param inputs the rows of each step it reads
        Plan plan(String port, List<Plan> inputs);
    }

    /// What a step gives, once its settings are checked.
    ///
    /// @param ports columns of each output, by name. A step that writes has none
    /// @param exchanged whether the members exchange rows to compute it, so that the result is worth keeping
    /// @param target where it writes, or null
    /// @param map map of the cluster that it reads or writes, or null. A reader of a map has no planner
    record Shape(
            SequencedMap<String, List<Column>> ports, boolean exchanged, Planner planner, Target target, String map) {
        private static final String OUTPUT = "output";

        /// Whether it reads the frozen copy of its map.
        boolean frozen() {
            return map != null && target == null;
        }

        static Shape writer(String destination, String target, UnaryOperator<Plan> planner) {
            return writer(destination, target, planner, null);
        }

        static Shape writer(String destination, String target, UnaryOperator<Plan> planner, String map) {
            return new Shape(
                    new LinkedHashMap<>(),
                    false,
                    (port, inputs) -> planner.apply(inputs.getFirst()),
                    new Target(destination, target),
                    map);
        }

        /// A result that is not worth keeping when only one step reads it.
        static Shape of(List<Column> columns, Function<List<Plan>, Plan> planner) {
            var ports = new LinkedHashMap<String, List<Column>>();
            ports.put(OUTPUT, List.copyOf(columns));
            return new Shape(ports, false, (port, inputs) -> planner.apply(inputs), null, null);
        }

        /// The rows of a map.
        static Shape map(String map, List<Column> columns) {
            var ports = new LinkedHashMap<String, List<Column>>();
            ports.put(OUTPUT, List.copyOf(columns));
            return new Shape(ports, false, null, null, map);
        }

        static Shape single(List<Column> columns, boolean exchanged, UnaryOperator<Plan> planner) {
            var ports = new LinkedHashMap<String, List<Column>>();
            ports.put(OUTPUT, List.copyOf(columns));
            return new Shape(
                    ports,
                    exchanged,
                    (port, inputs) -> planner.apply(inputs.isEmpty() ? null : inputs.getFirst()),
                    null,
                    null);
        }
    }

    private static Database database(Settings settings) {
        String name = settings.text("database");
        if (Database.isName(name)) return new Database(name);
        throw settings.wrong(
                "database",
                "invalid name '" + name + "': give the name that the members know, in lower case letters, digits and"
                        + " '_', never an address");
    }

    private static String map(Settings settings) {
        String name = settings.text("map");
        if (name.isBlank()) throw settings.wrong("map", "'map' is empty: name a map");
        if (name.length() > MAX_MAP) throw settings.wrong("map", "'map' is over " + MAX_MAP + " characters");
        if (!name.startsWith(LegioConfig.RESERVED_MAP_PREFIX)) return name;
        throw settings.wrong("map", "'" + name + "' is a map of Legio itself: name one of an application");
    }

    private static String sqlName(Settings settings, String setting) {
        String name = settings.text(setting);
        if (Database.isSqlName(name)) return name;
        throw settings.wrong(
                setting,
                "invalid name '" + name + "' for a " + setting + ": use letters without accents, digits and '_'");
    }

    private static Expr condition(Settings settings, String setting, String text, List<Column> input, Values values) {
        try {
            return Formula.condition(text, input, values);
        } catch (IllegalArgumentException wrong) {
            throw settings.wrong(setting, "in '" + text + "', " + wrong.getMessage());
        }
    }

    /// The columns a reader declares.
    private static List<Column> declared(Settings settings) {
        var declared = settings.under("columns");
        var columns = new ArrayList<Column>();
        for (String name : declared.names()) columns.add(new Column(name, type(declared, name)));
        if (columns.isEmpty()) throw settings.wrong("columns", "'columns' is empty: name those to read");
        return columns;
    }

    private static String path(Settings settings, String name) {
        String path = settings.text(name);
        String refusal = Folder.refusal(path);
        if (refusal != null) throw settings.wrong(name, "'" + name + "' " + refusal);
        return path;
    }

    /// The columns a light step gives, each with what computes it.
    private record Columns(List<Column> columns, List<Expr> values) {
        Columns() {
            this(new ArrayList<>(), new ArrayList<>());
        }

        void add(Column column, Expr value) {
            columns.add(column);
            values.add(value);
        }

        /// The columns of `input`, where some are computed again. The new ones come last.
        static Columns replaced(List<Column> input, Map<String, Expr> computed) {
            var result = new Columns();
            for (int i = 0; i < input.size(); i++) {
                var column = input.get(i);
                var value = computed.getOrDefault(column.name(), field(input, i));
                result.add(new Column(column.name(), value.type()), value);
            }
            var known = input.stream().map(Column::name).toList();
            computed.forEach((name, value) -> {
                if (!known.contains(name)) result.add(new Column(name, value.type()), value);
            });
            return result;
        }

        /// @param setting the one that names the columns
        Shape shape(Settings settings, String setting) {
            if (columns.isEmpty()) throw settings.wrong(setting, "no column is left");
            var names = new HashSet<String>();
            for (var column : columns) {
                if (column.name().isBlank()) throw settings.wrong(setting, "a column needs a name");
                if (names.add(column.name())) continue;
                throw settings.wrong(setting, "two columns are named '" + column.name() + "'");
            }
            return Shape.single(
                    columns,
                    false,
                    plan -> new Plan.Each(
                            plan, values, columns.stream().map(Column::name).toList()));
        }
    }

    /// @param columns those of the result
    private record Matched(List<Column> columns, Match match) {}

    /// Finds the columns of two steps whose rows are put side by side.
    ///
    /// @param taken columns of the second to add, or null for all but the keys
    private static Matched match(List<Input> inputs, Settings settings, List<String> keys, List<String> taken) {
        var left = inputs.get(0);
        var right = inputs.get(1);
        if (keys.isEmpty()) throw settings.wrong("keyColumns", "'keyColumns' is empty: name at least one column");
        var leftKeys = new ArrayList<Integer>();
        var rightKeys = new ArrayList<Integer>();
        for (String key : keys) {
            int a = place(settings, "keyColumns", key, left);
            int b = place(settings, "keyColumns", key, right);
            if (leftKeys.contains(a)) throw settings.wrong("keyColumns", "'" + key + "' is given twice");
            requireSameType(
                    settings,
                    "keyColumns",
                    left.columns().get(a),
                    left,
                    right.columns().get(b),
                    right);
            leftKeys.add(a);
            rightKeys.add(b);
        }
        var added = new ArrayList<Integer>();
        if (taken == null) {
            for (int i = 0; i < right.columns().size(); i++) if (!rightKeys.contains(i)) added.add(i);
        } else {
            for (String name : taken) added.add(place(settings, "take", name, right));
        }
        var columns = new ArrayList<>(left.columns());
        for (int place : added) {
            var column = right.columns().get(place);
            if (columns.stream().anyMatch(known -> known.name().equals(column.name()))) {
                throw settings.wrong(
                        taken == null ? "keyColumns" : "take",
                        "two columns would be named '" + column.name() + "': rename that of '" + right.name()
                                + "' before with Rename");
            }
            columns.add(column);
        }
        var names = columns.stream().map(Column::name).toList();
        return new Matched(
                columns, new Match(keys, leftKeys, rightKeys, left.columns().size(), added, names));
    }

    private static int place(Settings settings, String setting, String name, Input input) {
        var names = input.columns().stream().map(Column::name).toList();
        if (names.contains(name)) return names.indexOf(name);
        throw settings.wrong(
                setting, "'" + input.name() + "' has no column '" + name + "'" + Words.expected(name, names));
    }

    private static void requireSameType(Settings settings, String setting, Column a, Input in, Column b, Input other) {
        if (a.type() == b.type()) return;
        throw settings.wrong(
                setting,
                "'" + a.name() + "' is a " + a.type() + " in '" + in.name() + "' and a " + b.type() + " in '"
                        + other.name() + "': change one before with Cast");
    }

    private static Expr field(List<Column> columns, int place) {
        return new Expr.Field(
                place, columns.get(place).name(), columns.get(place).type());
    }

    private static Type type(Settings settings, String name) {
        var type = Type.named(settings.raw(name));
        if (type != null) return type;
        throw settings.wrong(name, "unknown type '" + settings.raw(name) + "'. Expected one of: " + Type.names());
    }

    private static void requireSome(Settings settings, String name, Settings under) {
        if (under.names().isEmpty()) throw settings.wrong(name, "'" + name + "' is empty: name at least one column");
    }

    /// {@return the places of the columns that a list names, at least one}
    private static List<Integer> columns(Settings settings, String setting, List<Column> columns) {
        var places = new ArrayList<Integer>();
        for (String name : settings.list(setting)) {
            int place = column(settings, setting, name, columns);
            if (places.contains(place)) throw settings.wrong(setting, "'" + name + "' is given twice");
            places.add(place);
        }
        if (places.isEmpty()) throw settings.wrong(setting, "'" + setting + "' is empty: name at least one column");
        return places;
    }

    private static int column(Settings settings, String setting, String name, List<Column> columns) {
        for (int i = 0; i < columns.size(); i++) if (columns.get(i).name().equals(name)) return i;
        throw settings.wrong(
                setting,
                "unknown column '" + name + "'"
                        + Words.expected(
                                name, columns.stream().map(Column::name).toList()));
    }
}
