package io.fginc.legio.workflow.yaml;

import io.fginc.legio.workflow.yaml.internal.Column;
import io.fginc.legio.workflow.yaml.internal.CsvFolder;
import io.fginc.legio.workflow.yaml.internal.Expr;
import io.fginc.legio.workflow.yaml.internal.Folder;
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
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/// The ready-made steps, by the `type` a file gives.
enum Component {
    CSV_READER("CsvReader", false) {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            String path = path(settings, "path");
            char delimiter = settings.character("delimiter", ',');
            boolean header = settings.flag("header", true);
            var declared = settings.under("columns");
            var columns = new ArrayList<Column>();
            for (String name : declared.names()) {
                columns.add(new Column(name, type(declared, name)));
            }
            if (columns.isEmpty()) throw settings.wrong("columns", "'columns' is empty: name those to read");
            return Shape.single(columns, false, plan -> new Plan.Csv(path, delimiter, header, columns));
        }
    },

    ROW_FILTER("RowFilter", true) {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            String text = settings.raw("filter");
            try {
                var condition = Formula.condition(text, input, values);
                var ports = new LinkedHashMap<String, List<Column>>();
                ports.put(ON, input);
                ports.put(OFF, input);
                return new Shape(ports, false, (port, plan) -> new Plan.Where(plan, condition, port.equals(ON)), null);
            } catch (IllegalArgumentException wrong) {
                throw settings.wrong("filter", "in '" + text + "', " + wrong.getMessage());
            }
        }
    },

    SELECT("Select", true) {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var result = new Columns();
            for (int i : columns(settings, "columns", input)) result.add(input.get(i), field(input, i));
            return result.shape(settings, "columns");
        }
    },

    DROP("Drop", true) {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var dropped = columns(settings, "columns", input);
            var result = new Columns();
            for (int i = 0; i < input.size(); i++) if (!dropped.contains(i)) result.add(input.get(i), field(input, i));
            return result.shape(settings, "columns");
        }
    },

    RENAME("Rename", true) {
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

    APPLY("Apply", true) {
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

    CAST("Cast", true) {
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

    FILL("Fill", true) {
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

    DISTINCT("Distinct", true) {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            var keys = settings.has("keyColumns")
                    ? columns(settings, "keyColumns", input)
                    : IntStream.range(0, input.size()).boxed().toList();
            var names = input.stream().map(Column::name).toList();
            return Shape.single(input, true, plan -> new Plan.Unique(plan, keys, names));
        }
    },

    AGGREGATE("Aggregate", true) {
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

    CSV_WRITER("CsvWriter", true) {
        @Override
        Shape shape(Settings settings, Values values, List<Column> input) {
            String target = CsvFolder.target(
                    path(settings, "folder"),
                    settings.character("delimiter", ','),
                    settings.flag("header", true),
                    settings.flag("overwrite", false));
            return new Shape(
                    new LinkedHashMap<>(),
                    false,
                    (port, plan) -> new Plan.Plain(plan),
                    new Target(CsvFolder.NAME, target));
        }
    };

    static final String ON = "filter_on";
    static final String OFF = "filter_off";

    private static final Map<String, Component> BY_TYPE =
            Arrays.stream(values()).collect(Collectors.toMap(component -> component.type, component -> component));

    private final String type;
    /// Whether it reads the rows of another step.
    private final boolean reads;

    Component(String type, boolean reads) {
        this.type = type;
        this.reads = reads;
    }

    static Component named(String type) {
        return BY_TYPE.get(type);
    }

    static List<String> types() {
        return Arrays.stream(values()).map(component -> component.type).toList();
    }

    boolean reads() {
        return reads;
    }

    /// Checks the settings of a step.
    ///
    /// @param input columns of the rows it reads, or null
    /// @throws WorkflowFileException if a setting is wrong
    abstract Shape shape(Settings settings, Values values, List<Column> input);

    /// Where a step writes, for [io.fginc.legio.workflow.Workflow.Builder#export].
    record Target(String destination, String target) {}

    interface Planner {
        /// @param port one of those of the [Shape]
        /// @param input the rows it reads, or null
        Plan plan(String port, Plan input);
    }

    /// What a step gives, once its settings are checked.
    ///
    /// @param ports columns of each output, by name. A step that writes has none
    /// @param exchanged whether the members exchange rows to compute it, so that the result is worth keeping
    /// @param target where it writes, or null
    record Shape(SequencedMap<String, List<Column>> ports, boolean exchanged, Planner planner, Target target) {
        private static final String OUTPUT = "output";

        static Shape single(List<Column> columns, boolean exchanged, java.util.function.UnaryOperator<Plan> planner) {
            var ports = new LinkedHashMap<String, List<Column>>();
            ports.put(OUTPUT, List.copyOf(columns));
            return new Shape(ports, exchanged, (port, input) -> planner.apply(input), null);
        }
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
