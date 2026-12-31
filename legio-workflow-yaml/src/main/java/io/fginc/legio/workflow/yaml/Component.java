package io.fginc.legio.workflow.yaml;

import io.fginc.legio.workflow.yaml.internal.Column;
import io.fginc.legio.workflow.yaml.internal.CsvFolder;
import io.fginc.legio.workflow.yaml.internal.Folder;
import io.fginc.legio.workflow.yaml.internal.Plan;
import io.fginc.legio.workflow.yaml.internal.Total;
import io.fginc.legio.workflow.yaml.internal.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.stream.Collectors;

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
                var type = Type.named(declared.raw(name));
                if (type == null) {
                    throw declared.wrong(
                            name, "unknown type '" + declared.raw(name) + "'. Expected one of: " + Type.names());
                }
                columns.add(new Column(name, type));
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

    private static int column(Settings settings, String setting, String name, List<Column> columns) {
        for (int i = 0; i < columns.size(); i++) if (columns.get(i).name().equals(name)) return i;
        throw settings.wrong(
                setting,
                "unknown column '" + name + "'"
                        + Words.expected(
                                name, columns.stream().map(Column::name).toList()));
    }
}
