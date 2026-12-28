package io.fginc.legio.dataset.api;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * One record of a table: named columns and their values, any of which may be {@code null}. What
 * the {@link DataSource}s of files and databases give, what their {@link DataSink}s write, and what
 * a {@link Filter} reads.
 *
 * <pre>{@code
 * Row row = Row.of(List.of("id", "city"), 42, "Lyon");
 * String city = (String) row.get("city");
 * }</pre>
 *
 * <p>A column is found by its exact name first, then ignoring case: databases often change the
 * case of the names they are given. Rows are immutable and travel between members like any record
 * (see {@link Dataset}); rows read together share their list of columns.
 *
 * @param columns the column names, distinct
 * @param values  one per column, in the same order
 */
public record Row(List<String> columns, List<Object> values) implements Serializable {

    /// Pairs column names with values in order. Both lists are copied and must have the same size.
    ///
    /// @param columns the column names, distinct
    /// @param values one per column, in the same order
    public Row {
        columns = List.copyOf(columns);
        values = Collections.unmodifiableList(new ArrayList<>(values));
        if (columns.size() != values.size()) {
            throw new IllegalArgumentException(columns.size() + " columns but " + values.size() + " values");
        }
    }

    /// A row of these columns and values, in order.
    ///
    /// @param columns column names in the same order as the supplied values
    /// @param values field values in column order
    /// @return a row preserving the supplied order
    public static Row of(List<String> columns, Object... values) {
        return new Row(columns, Arrays.asList(values));
    }

    /// A row of the entries of `map`, in its order; keys are turned into column names with `toString`.
    ///
    /// @param map entries whose keys name the columns and whose values populate the row
    /// @return a row preserving the supplied order
    public static Row of(Map<?, ?> map) {
        List<String> columns = new ArrayList<>(map.size());
        List<Object> values = new ArrayList<>(map.size());
        map.forEach((k, v) -> {
            columns.add(String.valueOf(k));
            values.add(v);
        });
        return new Row(columns, values);
    }

    /// {@return the number of columns}
    public int size() {
        return columns.size();
    }

    /// The value of column `i`, from 0.
    ///
    /// @param i zero-based column position
    /// @return the field value, possibly `null`
    public Object get(int i) {
        return values.get(i);
    }

    /// The value of column `column`.
    ///
    /// @param column column name to resolve, first exactly and then ignoring case
    /// @return the field value, possibly `null`
    /// @throws IllegalArgumentException when the row has no such column
    public Object get(String column) {
        int i = indexOf(column);
        if (i < 0) {
            throw new IllegalArgumentException("No column '" + column + "' in " + columns);
        }
        return values.get(i);
    }

    /// Whether the row has column `column`.
    ///
    /// @param column column name to resolve, first exactly and then ignoring case
    /// @return whether the row defines that column
    public boolean has(String column) {
        return indexOf(column) >= 0;
    }

    /// The position of column `column`, by exact name then ignoring case; -1 when absent.
    ///
    /// @param column column name to resolve, first exactly and then ignoring case
    /// @return the zero-based column position, or -1 if absent
    public int indexOf(String column) {
        Objects.requireNonNull(column, "column");
        int i = columns.indexOf(column);
        if (i >= 0) {
            return i;
        }
        for (int j = 0; j < columns.size(); j++) {
            if (columns.get(j).equalsIgnoreCase(column)) {
                return j;
            }
        }
        return -1;
    }

    /// {@return the columns and values, in order}
    public Map<String, Object> toMap() {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            map.put(columns.get(i), values.get(i));
        }
        return map;
    }

    @Override
    public String toString() {
        return toMap().toString();
    }
}
