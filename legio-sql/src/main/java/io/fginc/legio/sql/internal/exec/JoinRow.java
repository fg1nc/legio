package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.KeyedDataset.Joined;
import io.fginc.legio.dataset.api.KeyedDataset.Side;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.stream.IntStream;

/**
 * Builds the rows of a join from those of its sides: the fields of one table, then those of the other, {@code null} for
 * the fields nothing uses and for a side without any match.
 *
 * @param width  the number of fields
 * @param first  the fields that the values of the first side fill, in their order
 * @param second those of the second side
 */
public record JoinRow(int width, List<Integer> first, List<Integer> second) implements Serializable {

    /** The values of a row to send, those at {@code fields}. */
    public record Sent(List<Integer> fields) implements Dataset.Function<Object[], List<Object>> {
        @Override
        public List<Object> apply(Object[] row) {
            List<Object> values = new ArrayList<>(fields.size());
            for (int field : fields) {
                values.add(row[field]);
            }
            return values;
        }
    }

    /** A pair of rows of the same key, or a row alone, as a row. */
    public record OfPair<P extends Joined<?, ?>>(JoinRow join)
            implements Dataset.Function<Map.Entry<List<Object>, P>, Object[]> {
        @Override
        public Object[] apply(Map.Entry<List<Object>, P> pair) {
            return join.row(
                    values(pair.getValue().left()), values(pair.getValue().right()));
        }

        private static List<?> values(Object side) {
            return (List<?>) (side instanceof Side<?> s ? s.value() : side);
        }
    }

    /** A row to send marked with its side, 0 or 1. */
    public record Marked(int side, JoinKey key, Sent sent) implements Dataset.Function<Object[], List<Object>> {
        @Override
        public List<Object> apply(Object[] row) {
            return Arrays.asList(key.apply(row), side, sent.apply(row));
        }
    }

    /** The key of a marked row. */
    public record MarkedKey() implements Dataset.Function<List<Object>, List<Object>> {
        @Override
        @SuppressWarnings("unchecked")
        public List<Object> apply(List<Object> marked) {
            return (List<Object>) marked.getFirst();
        }
    }

    /** A marked row without its key. */
    public record MarkedRow() implements Dataset.Function<List<Object>, List<Object>> {
        @Override
        public List<Object> apply(List<Object> marked) {
            return List.of(marked.get(1), marked.get(2));
        }
    }

    /**
     * Every pair of marked rows of the same key that passes {@code condition}, and the rows of the preserved sides that
     * are in no such pair.
     *
     * @param secondPreserved whether the second side keeps its rows without a match; the first always does
     */
    public record Matching(JoinRow join, Expr condition, boolean secondPreserved)
            implements Dataset.Function<Map.Entry<List<Object>, List<List<Object>>>, Iterable<Object[]>> {
        @Override
        public Iterable<Object[]> apply(Map.Entry<List<Object>, List<List<Object>>> group) {
            List<List<?>> firsts = new ArrayList<>();
            List<List<?>> seconds = new ArrayList<>();
            for (List<Object> marked : group.getValue()) {
                (marked.getFirst().equals(0) ? firsts : seconds).add((List<?>) marked.getLast());
            }
            return () -> new Rows(firsts, seconds);
        }

        /** The rows of a key, one row of the first side at a time: all the pairs may be far more than the rows. */
        private final class Rows implements Iterator<Object[]> {
            private final Iterator<List<?>> firsts;
            private final List<List<?>> seconds;
            private final boolean[] matched;
            private boolean ended;
            private Iterator<Object[]> ready = Collections.emptyIterator();

            Rows(List<List<?>> firsts, List<List<?>> seconds) {
                this.firsts = firsts.iterator();
                this.seconds = seconds;
                this.matched = new boolean[seconds.size()];
            }

            @Override
            public boolean hasNext() {
                while (!ready.hasNext() && !ended) {
                    if (firsts.hasNext()) {
                        ready = pairs(firsts.next()).iterator();
                    } else {
                        ended = true;
                        ready = secondPreserved ? unmatched() : ready;
                    }
                }
                return ready.hasNext();
            }

            @Override
            public Object[] next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return ready.next();
            }

            private List<Object[]> pairs(List<?> one) {
                List<Object[]> rows = new ArrayList<>();
                for (int i = 0; i < matched.length; i++) {
                    Object[] row = join.row(one, seconds.get(i));
                    if (Boolean.TRUE.equals(condition.eval(row))) {
                        rows.add(row);
                        matched[i] = true;
                    }
                }
                return rows.isEmpty() ? Collections.singletonList(join.row(one, null)) : rows;
            }

            private Iterator<Object[]> unmatched() {
                return IntStream.range(0, matched.length)
                        .filter(i -> !matched[i])
                        .mapToObj(i -> join.row(null, seconds.get(i)))
                        .iterator();
            }
        }
    }

    private Object[] row(List<?> one, List<?> other) {
        Object[] row = new Object[width];
        fill(row, first, one);
        fill(row, second, other);
        return row;
    }

    private static void fill(Object[] row, List<Integer> fields, List<?> values) {
        if (values != null) {
            for (int i = 0; i < values.size(); i++) {
                row[fields.get(i)] = values.get(i);
            }
        }
    }
}
