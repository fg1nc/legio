package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Several aggregates computed together: a state is the list of theirs, in order.
 */
public record Aggregation(List<Aggregate> aggregates) implements Dataset.BinaryOperator<List<Object>> {

    /** The state of a group without any row. */
    public List<Object> none() {
        List<Object> states = new ArrayList<>(aggregates.size());
        aggregates.forEach(a -> states.add(a.none()));
        return states;
    }

    @Override
    public List<Object> apply(List<Object> a, List<Object> b) {
        List<Object> states = new ArrayList<>(aggregates.size());
        for (int i = 0; i < aggregates.size(); i++) {
            states.add(aggregates.get(i).merge(a.get(i), b.get(i)));
        }
        return states;
    }

    /** The state of a group of one row. */
    public record OfRow(List<Aggregate> aggregates) implements Dataset.Function<Object[], List<Object>> {
        @Override
        public List<Object> apply(Object[] row) {
            List<Object> states = new ArrayList<>(aggregates.size());
            for (Aggregate aggregate : aggregates) {
                states.add(aggregate.state(row));
            }
            return states;
        }
    }

    /** The row of a group: the values of its key, then the result of each aggregate. */
    public record Result(List<Aggregate> aggregates)
            implements Dataset.Function<Map.Entry<List<Object>, List<Object>>, Object[]> {
        @Override
        public Object[] apply(Map.Entry<List<Object>, List<Object>> group) {
            List<Object> row = new ArrayList<>(group.getKey());
            for (int i = 0; i < aggregates.size(); i++) {
                row.add(aggregates.get(i).result(group.getValue().get(i)));
            }
            return row.toArray();
        }
    }
}
