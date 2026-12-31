package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.Output;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;

/// Rows that one step computes at once. A plan holds the light steps of a file that need nothing kept between
/// them. Its rows have the columns the file gives, in order.
public sealed interface Plan extends Serializable {
    /// @param from outputs of the step that computes this plan
    Dataset<Row> rows(DatasetInputs in, List<Output<Row, Stored>> from);

    /// The same rows, each key once.
    default KeyedDataset<Row, Stored> stored(DatasetInputs in, List<Output<Row, Stored>> from) {
        return rows(in, from)
                .toKeyed(row -> row, row -> new Stored(1, List.of()))
                .reduceByKey((a, b) -> new Stored(Math.addExact(a.copies(), b.copies()), a.rest()));
    }

    /// The output of another step.
    ///
    /// @param index its place among those the step reads
    record Kept(int index, List<String> columns) implements Plan {
        public Kept {
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(DatasetInputs in, List<Output<Row, Stored>> from) {
            var names = columns;
            return in.dataset(from.get(index)).entries().flatMap(entry -> {
                var values = new ArrayList<>(entry.getKey().values());
                values.addAll(entry.getValue().rest());
                return Collections.nCopies(Math.toIntExact(entry.getValue().copies()), new Row(names, values));
            });
        }
    }

    /// See [CsvFiles].
    record Csv(String path, char delimiter, boolean header, List<Column> columns) implements Plan {
        public Csv {
            columns = List.copyOf(columns);
        }

        @Override
        public Dataset<Row> rows(DatasetInputs in, List<Output<Row, Stored>> from) {
            return in.read(new CsvFiles(path, delimiter, header, columns));
        }
    }

    /// @param on whether to keep the rows for which the condition is true, or all the others, where it is false or
    ///     unknown
    record Where(Plan input, Expr condition, boolean on) implements Plan {
        @Override
        public Dataset<Row> rows(DatasetInputs in, List<Output<Row, Stored>> from) {
            var test = condition;
            boolean kept = on;
            return input.rows(in, from).filter(row -> Boolean.TRUE.equals(test.value(row)) == kept);
        }
    }

    /// The same rows, whose decimal numbers are written without an exponent, for a text file.
    record Plain(Plan input) implements Plan {
        @Override
        public Dataset<Row> rows(DatasetInputs in, List<Output<Row, Stored>> from) {
            return input.rows(in, from)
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
        public Dataset<Row> rows(DatasetInputs in, List<Output<Row, Stored>> from) {
            var names = columns;
            return stored(in, from).entries().map(entry -> {
                var values = new ArrayList<>(entry.getKey().values());
                values.addAll(entry.getValue().rest());
                return new Row(names, values);
            });
        }

        @Override
        public KeyedDataset<Row, Stored> stored(DatasetInputs in, List<Output<Row, Stored>> from) {
            var indices = keys;
            var computed = totals;
            var names = columns.subList(0, keys.size()).stream().toList();
            return input.rows(in, from)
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

        /// Equal numbers make one group, however they are written.
        private static Object group(Object value) {
            if (value instanceof Double number) return number == 0 ? (Double) 0.0 : number;
            if (!(value instanceof BigDecimal number)) return value;
            var shortest = number.stripTrailingZeros();
            return shortest.scale() < 0 ? shortest.setScale(0) : shortest;
        }
    }
}
