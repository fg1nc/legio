package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Row;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/// Rows that one step computes at once. A plan holds the light steps of a file that need nothing kept between
/// them. Its rows have the columns the file gives, in order.
public sealed interface Plan extends Serializable
        permits Checked,
                Join,
                Lookup,
                Plan.All,
                Plan.Csv,
                Plan.Each,
                Plan.Grouped,
                Plan.Jdbc,
                Plan.Frozen,
                Plan.Kept,
                Plan.Keyed,
                Plan.Parquet,
                Plan.Plain,
                Plan.Unique,
                Plan.Where {
    /// @param in what the step that computes this plan reads
    Dataset<Row> rows(Inputs in);

    /// The same rows, each key once.
    default KeyedDataset<Row, Stored> stored(Inputs in) {
        return stored(rows(in));
    }

    /// {@return each row once, with how many times it comes}
    static KeyedDataset<Row, Stored> stored(Dataset<Row> rows) {
        return rows.toKeyed(row -> row, row -> new Stored(1, List.of())).reduceByKey(Stored::plus);
    }

    /// The output of another step.
    ///
    /// @param index its place among those the step reads
    record Kept(int index, List<String> columns) implements Plan {
        public Kept {
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            return rows(in.data().dataset(in.steps().get(index)), columns);
        }

        static Dataset<Row> rows(KeyedDataset<Row, Stored> stored, List<String> names) {
            return stored.entries()
                    .flatMap(entry -> Collections.nCopies(
                            Math.toIntExact(entry.getValue().copies()),
                            entry.getValue().row(names, entry.getKey())));
        }
    }

    /// See [CsvFiles].
    record Csv(String path, char delimiter, boolean header, boolean multiline, List<Column> columns) implements Plan {
        public Csv {
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            return in.data().read(new CsvFiles(path, delimiter, header, multiline, columns));
        }
    }

    /// See [ParquetFiles].
    record Parquet(String path, List<Column> columns) implements Plan {
        public Parquet {
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            return in.data().read(new ParquetFiles(path, columns));
        }
    }

    /// See [JdbcRows].
    record Jdbc(Database database, String table, List<Column> columns, JdbcRows.Ranges ranges) implements Plan {
        public Jdbc {
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            return in.data().read(new JdbcRows(database, table, columns, ranges));
        }
    }

    /// The columns a step declares, read from the frozen copy of a map whose values are rows.
    ///
    /// @param index its place among those the step reads
    /// @param map name of the map, for the messages
    record Frozen(int index, String map, List<Column> columns) implements Plan {
        public Frozen {
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            String from = map;
            var read = columns;
            var names = columns.stream().map(Column::name).toList();
            return in.data().dataset(in.maps().get(index)).entries().map(entry -> row(from, entry, read, names));
        }

        private static Row row(String map, Map.Entry<?, ?> entry, List<Column> columns, List<String> names) {
            // Whatever the map holds: its type is not checked before.
            Object value = entry.getValue();
            if (!(value instanceof Row row)) {
                throw new IllegalArgumentException("map '" + map + "' holds a "
                        + value.getClass().getSimpleName() + ", not a Row: a MapReader reads maps of rows");
            }
            var values = new Object[columns.size()];
            for (int i = 0; i < values.length; i++) {
                var column = columns.get(i);
                int place = row.columns().indexOf(column.name());
                if (place < 0) {
                    throw new IllegalArgumentException("map '" + map + "' has a row without a column '" + column.name()
                            + "'. Its columns: " + String.join(", ", row.columns()));
                }
                Object found = row.get(place);
                values[i] = found == null ? null : column.type().of(found);
                if (values[i] != null || found == null) continue;
                throw new IllegalArgumentException("map '" + map + "', column '" + column.name() + "' holds a "
                        + found.getClass().getSimpleName() + ", not a " + column.type());
            }
            return Row.of(names, values);
        }
    }

    /// The same rows, refused when a key is null or comes twice, so that each one has its own entry in a map.
    ///
    /// @param key index of the column
    record Keyed(Plan input, int key, String column) implements Plan {
        @Override
        public Dataset<Row> rows(Inputs in) {
            int place = key;
            String name = column;
            return input.rows(in)
                    .toKeyed(
                            row -> {
                                if (row.get(place) != null) return row.get(place);
                                throw new IllegalArgumentException("a row has no value in the key column '" + name
                                        + "': leave it out before with a RowFilter");
                            },
                            row -> row)
                    .reduceByKey((a, b) -> {
                        throw new IllegalArgumentException("several rows have the key " + a.get(place) + " in '" + name
                                + "': keep one of them before with Distinct or Aggregate");
                    })
                    .entries()
                    .map(Map.Entry::getValue);
        }
    }

    /// @param on whether to keep the rows for which the condition is true, or all the others, where it is false or
    ///     unknown
    record Where(Plan input, Expr condition, boolean on) implements Plan {
        @Override
        public Dataset<Row> rows(Inputs in) {
            var test = condition;
            boolean kept = on;
            return input.rows(in).filter(row -> Boolean.TRUE.equals(test.value(row)) == kept);
        }
    }

    /// The rows of several plans, which have the same columns.
    record All(List<Plan> inputs) implements Plan {
        public All {
            inputs = List.copyOf(inputs);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            var parts = inputs.stream().map(input -> input.rows(in)).toList();
            // By halves: the rows can move at each union, so the fewest unions on the way of each row.
            while (parts.size() > 1) {
                var halves = new ArrayList<Dataset<Row>>();
                for (int i = 0; i < parts.size(); i += 2) {
                    boolean alone = i + 1 == parts.size();
                    halves.add(alone ? parts.get(i) : parts.get(i).union(parts.get(i + 1)));
                }
                parts = halves;
            }
            return parts.getFirst();
        }
    }

    /// Other columns computed from those of each row.
    ///
    /// @param values one for each column
    record Each(Plan input, List<Expr> values, List<String> columns) implements Plan {
        public Each {
            values = List.copyOf(values);
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            var computed = values;
            var names = columns;
            return input.rows(in)
                    .map(row -> new Row(
                            names,
                            computed.stream().map(value -> value.value(row)).toList()));
        }
    }

    /// The same rows, whose decimal numbers are written without an exponent, for a text file.
    record Plain(Plan input) implements Plan {
        @Override
        public Dataset<Row> rows(Inputs in) {
            return input.rows(in)
                    .map(row -> new Row(
                            row.columns(),
                            row.values().stream().map(Plain::text).toList()));
        }

        private static Object text(Object value) {
            return value instanceof BigDecimal number ? number.toPlainString() : value;
        }
    }

    /// One row per group.
    ///
    /// @param keys indices of the columns that make a group
    /// @param columns names of the keys, then of the totals
    record Grouped(Plan input, List<Integer> keys, List<Total> totals, List<String> columns) implements Plan {
        public Grouped {
            keys = List.copyOf(keys);
            totals = List.copyOf(totals);
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            var names = columns;
            return stored(in).entries().map(entry -> entry.getValue().row(names, entry.getKey()));
        }

        @Override
        public KeyedDataset<Row, Stored> stored(Inputs in) {
            var indices = keys;
            var computed = totals;
            var names = columns.subList(0, keys.size()).stream().toList();
            return input.rows(in)
                    .toKeyed(
                            row -> new Row(
                                    names,
                                    indices.stream().map(i -> group(row.get(i))).toList()),
                            row -> new Stored(
                                    1, computed.stream().map(t -> t.start(row)).toList()))
                    .reduceByKey((a, b) -> new Stored(
                            1,
                            IntStream.range(0, computed.size())
                                    .mapToObj(i -> computed.get(i)
                                            .merge(a.rest().get(i), b.rest().get(i)))
                                    .toList()))
                    .mapValues(state -> new Stored(
                            1,
                            IntStream.range(0, computed.size())
                                    .mapToObj(i ->
                                            computed.get(i).finish(state.rest().get(i)))
                                    .toList()));
        }
    }

    /// One row for each value of some columns.
    ///
    /// @param keys indices of these columns
    /// @param columns names of all the columns, in the order of the rows
    record Unique(Plan input, List<Integer> keys, List<String> columns) implements Plan {
        public Unique {
            keys = List.copyOf(keys);
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(Inputs in) {
            var names = columns;
            return stored(in).entries().map(entry -> entry.getValue().row(names, entry.getKey()));
        }

        @Override
        public KeyedDataset<Row, Stored> stored(Inputs in) {
            var indices = keys;
            var names = keys.stream().map(columns::get).toList();
            var others = IntStream.range(0, columns.size())
                    .filter(i -> !keys.contains(i))
                    .boxed()
                    .toList();
            return input.rows(in)
                    .toKeyed(
                            row -> new Row(
                                    names,
                                    indices.stream().map(i -> group(row.get(i))).toList()),
                            row -> new Stored(1, others.stream().map(row::get).toList()))
                    .reduceByKey((a, b) -> compare(a.rest(), b.rest()) <= 0 ? a : b);
        }

        /// An order without ties, so that a task that runs again keeps the same row.
        private static int compare(List<Object> a, List<Object> b) {
            for (int i = 0; i < a.size(); i++) {
                Object x = a.get(i);
                Object y = b.get(i);
                if (x == null && y == null) continue;
                if (x == null || y == null) return x == null ? 1 : -1;
                int order = Expr.compare(x, y);
                if (order == 0) order = x.toString().compareTo(y.toString()); // 1.5 and 1.50
                if (order != 0) return order;
            }
            return 0;
        }
    }

    /// Equal numbers make one group, however they are written.
    static Object group(Object value) {
        if (value instanceof Double number) return number == 0 ? (Double) 0.0 : number;
        if (!(value instanceof BigDecimal number)) return value;
        var shortest = number.stripTrailingZeros();
        return shortest.scale() < 0 ? shortest.setScale(0) : shortest;
    }
}
