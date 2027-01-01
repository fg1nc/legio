package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Row;
import java.io.Serializable;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/// The same rows, once they follow all the rules. A row or a number of rows that does not makes the step fail.
///
/// @param columns names of all the columns
/// @param filled indices of the columns that are never null
/// @param unique indices of the columns whose values, together, come only once. None for no rule
/// @param condition what is true for each row, or null
/// @param text the condition, as the file gives it
/// @param count how many rows are expected, or null
public record Checked(
        Plan input,
        List<String> columns,
        List<Integer> filled,
        List<Integer> unique,
        Expr condition,
        String text,
        Count count)
        implements Plan {
    private static final int MAX_EXAMPLE = 300;
    /// Key of the number of rows, among the rows. A row always has columns.
    private static final Row NUMBER = Row.of(List.of());

    public Checked {
        columns = List.copyOf(columns);
        filled = List.copyOf(filled);
        unique = List.copyOf(unique);
    }

    /// @param least fewest rows
    /// @param most most rows
    public record Count(long least, long most) implements Serializable {
        void require(long rows) {
            if (rows >= least && rows <= most) return;
            throw new IllegalArgumentException("there are " + rows + " rows, and 'rows' expects "
                    + (rows < least ? "at least " + least : "at most " + most));
        }
    }

    @Override
    public Dataset<Row> rows(Inputs in) {
        var names = columns;
        return Kept.rows(stored(in), names);
    }

    @Override
    public KeyedDataset<Row, Stored> stored(Inputs in) {
        var rows = once(input.rows(in).map(rule()));
        if (count == null) return Plan.stored(rows);
        // Counted on the way, so that the source is read only once.
        var expected = count;
        var one = new Stored(1, List.of());
        return rows.flatMap(row -> List.of(entry(row, one), entry(NUMBER, one)))
                .union(in.data().read(new None()).map(none -> entry(NUMBER, new Stored(0, List.of()))))
                .toKeyed(Map.Entry::getKey, Map.Entry::getValue)
                .reduceByKey(Stored::plus)
                .entries()
                .filter(entry -> {
                    if (!entry.getKey().columns().isEmpty()) return true;
                    expected.require(entry.getValue().copies());
                    return false;
                })
                .toKeyed(Map.Entry::getKey, Map.Entry::getValue);
    }

    private static Map.Entry<Row, Stored> entry(Row key, Stored value) {
        return new SimpleImmutableEntry<>(key, value);
    }

    /// {@return what gives each row back, or refuses it}
    private Dataset.Function<Row, Row> rule() {
        var names = columns;
        var places = filled;
        var test = condition;
        String shown = text;
        return row -> {
            for (int place : places) {
                if (row.get(place) != null) continue;
                throw new IllegalArgumentException(
                        "'" + names.get(place) + "' has no value in the row " + example(row));
            }
            if (test == null || Boolean.TRUE.equals(test.value(row))) return row;
            throw new IllegalArgumentException("'" + shown + "' is not true for the row " + example(row));
        };
    }

    private Dataset<Row> once(Dataset<Row> rows) {
        if (unique.isEmpty()) return rows;
        var places = unique;
        var names = unique.stream().map(columns::get).toList();
        return rows.toKeyed(row -> key(row, places, names), row -> row)
                .reduceByKey((a, b) -> {
                    throw new IllegalArgumentException("several rows have " + example(key(a, places, names)));
                })
                .values();
    }

    private static Row key(Row row, List<Integer> places, List<String> names) {
        return new Row(names, places.stream().map(i -> Plan.group(row.get(i))).toList());
    }

    /// The status of a workflow stays on disk: a short text.
    private static String example(Row row) {
        String text = row.toString();
        return text.length() <= MAX_EXAMPLE ? text : text.substring(0, MAX_EXAMPLE) + "…";
    }

    /// One element that says nothing, so that there is something to count when there is no row.
    record None() implements DataSource<Boolean, None.Only> {
        record Only() implements DataSource.Split {}

        @Override
        public List<Only> splits() {
            return List.of(new Only());
        }

        @Override
        public Iterator<Boolean> read(Only split, Filter filter, TaskContext task) {
            return Stream.of(true).iterator();
        }
    }
}
