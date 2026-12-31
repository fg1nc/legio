package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Row;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/// Which columns make two rows match, and what the row that holds both contains: all the columns on the left, then
/// some of those on the right.
///
/// @param keys names of the columns to compare, the same on both sides
/// @param leftKeys their places on the left
/// @param rightKeys their places on the right
/// @param leftSize number of columns on the left
/// @param taken places of the columns to add from the right
/// @param columns names of the result
public record Match(
        List<String> keys,
        List<Integer> leftKeys,
        List<Integer> rightKeys,
        int leftSize,
        List<Integer> taken,
        List<String> columns)
        implements Serializable {
    public Match {
        keys = List.copyOf(keys);
        leftKeys = List.copyOf(leftKeys);
        rightKeys = List.copyOf(rightKeys);
        taken = List.copyOf(taken);
        columns = List.copyOf(columns);
    }

    KeyedDataset<Row, Row> left(Dataset<Row> rows, boolean unmatched) {
        return keyed(rows, leftKeys, unmatched, "left");
    }

    KeyedDataset<Row, Row> right(Dataset<Row> rows, boolean unmatched) {
        return keyed(rows, rightKeys, unmatched, "right");
    }

    /// As in SQL, a null key matches nothing, not even another null.
    ///
    /// @param unmatched whether the result has the rows without a match
    private KeyedDataset<Row, Row> keyed(Dataset<Row> rows, List<Integer> places, boolean unmatched, String side) {
        var names = keys;
        var alone = new ArrayList<>(keys);
        alone.add("");
        var kept = unmatched ? rows : rows.filter(row -> !hasNull(row, places));
        return kept.keyBy(row -> {
            var values = new ArrayList<>();
            for (int place : places) values.add(Plan.group(row.get(place)));
            if (!values.contains(null)) return new Row(names, values);
            values.add(side);
            return new Row(alone, values);
        });
    }

    private static boolean hasNull(Row row, List<Integer> places) {
        for (int place : places) if (row.get(place) == null) return true;
        return false;
    }

    /// {@return one of two rows on the right with the same key, whose columns to add are the same}
    /// @throws IllegalArgumentException if they differ: nothing says which one to take
    Row same(Row a, Row b) {
        for (int place : taken) {
            if (Objects.equals(a.get(place), b.get(place))) continue;
            var values = rightKeys.stream().map(a::get).toList();
            throw new IllegalArgumentException("the lookup has several rows for " + new Row(keys, values)
                    + ": keep one before with Distinct, or use a Join");
        }
        return a;
    }

    /// Puts two rows side by side. One of them can be null.
    Row row(Row left, Row right) {
        var values = new ArrayList<>(columns.size());
        for (int i = 0; i < leftSize; i++) {
            if (left != null) {
                values.add(left.get(i));
            } else {
                int key = leftKeys.indexOf(i);
                values.add(key < 0 ? null : right.get(rightKeys.get(key)));
            }
        }
        for (int place : taken) values.add(right == null ? null : right.get(place));
        return new Row(columns, values);
    }
}
