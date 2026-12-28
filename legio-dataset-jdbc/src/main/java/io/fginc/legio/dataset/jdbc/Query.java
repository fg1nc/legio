package io.fginc.legio.dataset.jdbc;

import io.fginc.legio.dataset.api.Filter;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * The statement that reads some rows of a {@link Relation}, and what is left to do on its rows.
 *
 * @param sql        the statement
 * @param parameters the values of its {@code ?}
 * @param fetched    the names of the columns it gives, {@code null} when only its result tells them
 * @param kept       indexes in {@code fetched} of the columns of the rows of the source, {@code null} with it
 * @param check      the condition to test on each row fetched, {@code null} for none
 */
record Query(String sql, List<Object> parameters, List<String> fetched, List<Integer> kept, Filter check) {

    /** Every column of the rows of {@code from} for which {@code range} holds, without knowing them. */
    static Query all(String from, List<String> range, List<Object> bounds) {
        return new Query("SELECT *" + tail(from, range), bounds, null, null, null);
    }

    private static String tail(String from, List<String> where) {
        return " FROM " + from + (where.isEmpty() ? "" : " WHERE " + String.join(" AND ", where));
    }

    /**
     * @param columns names of the columns to give, {@code null} for all
     * @param filter  the condition of the rows to give, {@code null} for all
     * @param range   more conditions, for the database only
     * @param bounds  the values of their {@code ?}
     * @throws IllegalArgumentException when the relation has no such column
     */
    static Query of(Relation relation, List<String> columns, Filter filter, List<String> range, List<Object> bounds) {
        Conditions conditions = Conditions.of(relation, filter);
        List<String> where = new ArrayList<>(range);
        List<Object> parameters = new ArrayList<>(bounds);
        where.addAll(conditions.sql());
        parameters.addAll(conditions.parameters());
        String tail = tail(relation.from(), where);

        List<Integer> kept = new ArrayList<>();
        if (columns != null) {
            for (String column : columns) {
                int index = relation.index(column);
                if (index < 0) {
                    throw new IllegalArgumentException("No column " + column + ", only "
                            + relation.columns().stream()
                                    .map(Relation.Column::name)
                                    .toList());
                }
                if (kept.contains(index)) {
                    throw new IllegalArgumentException("Column " + column + " asked twice");
                }
                kept.add(index);
            }
            Set<Integer> fetched = new LinkedHashSet<>(kept);
            if (conditions.check() != null) {
                conditions.check().columns().stream().map(relation::index).forEach(fetched::add);
            }
            List<String> references = new ArrayList<>();
            for (int index : fetched) {
                references.add(index < 0 ? null : relation.reference(index));
            }
            if (!references.contains(null)) {
                return new Query(
                        "SELECT " + (references.isEmpty() ? "1" : String.join(", ", references)) + tail,
                        parameters,
                        fetched.stream()
                                .map(i -> relation.columns().get(i).name())
                                .toList(),
                        IntStream.range(0, kept.size()).boxed().toList(),
                        conditions.check());
            }
        } else {
            for (int i = 0; i < relation.columns().size(); i++) {
                kept.add(i);
            }
        }
        // Every column too when no text names one of those wanted alone, as in a query that gives two of a name.
        return new Query(
                "SELECT *" + tail,
                parameters,
                relation.columns().stream().map(Relation.Column::name).toList(),
                kept,
                conditions.check());
    }
}
