package io.fginc.legio.dataset.api;

import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.LongStream;

/** The narrow transformations of datasets, as {@link DatasetPlan.Op}s. */
final class DatasetOps {

    private DatasetOps() {}

    record MapEach(Function<Object, Object> function) implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return elements.hasNext();
                }

                @Override
                public Object next() {
                    return function.apply(elements.next());
                }
            };
        }

        @Override
        public String name() {
            return "map";
        }
    }

    record Filter(Predicate<Object> predicate) implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new Iterator<>() {
                private Object next;
                private boolean ready;

                @Override
                public boolean hasNext() {
                    while (!ready && elements.hasNext()) {
                        Object candidate = elements.next();
                        if (predicate.test(candidate)) {
                            next = candidate;
                            ready = true;
                        }
                    }
                    return ready;
                }

                @Override
                public Object next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    ready = false;
                    return next;
                }
            };
        }

        @Override
        public String name() {
            return "filter";
        }

        @Override
        public boolean keepsKeys() {
            return true;
        }
    }

    record FlatMap(Function<Object, Iterable<?>> function) implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new Iterator<>() {
                private Iterator<?> current = Collections.emptyIterator();

                @Override
                public boolean hasNext() {
                    while (!current.hasNext() && elements.hasNext()) {
                        Iterable<?> produced = function.apply(elements.next());
                        current = produced == null ? Collections.emptyIterator() : produced.iterator();
                    }
                    return current.hasNext();
                }

                @Override
                public Object next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    return current.next();
                }
            };
        }

        @Override
        public String name() {
            return "flatMap";
        }
    }

    record Partitions(Dataset.PartitionFunction<Object, Object> function) implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) throws Exception {
            Iterator<Object> result = function.apply(elements);
            return result == null ? Collections.emptyIterator() : result;
        }

        @Override
        public String name() {
            return "mapPartitions";
        }
    }

    /** Element → entry of {@code key(element)} and {@code value(element)}. */
    record ToEntry(Function<Object, Object> key, Function<Object, Object> value, String name)
            implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new MapEach(e -> new SimpleImmutableEntry<>(key.apply(e), value.apply(e))).apply(elements);
        }
    }

    /** Entry → entry with the same key and {@code function(value)}. */
    record MapValues(Function<Object, Object> function) implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new MapEach(e -> {
                        Map.Entry<?, ?> entry = (Map.Entry<?, ?>) e;
                        return new SimpleImmutableEntry<>(entry.getKey(), function.apply(entry.getValue()));
                    })
                    .apply(elements);
        }

        @Override
        public String name() {
            return "mapValues";
        }

        @Override
        public boolean keepsKeys() {
            return true;
        }
    }

    /** Keeps the entries whose key and value pass {@code predicate}. */
    record FilterEntries(BiPredicate<Object, Object> predicate) implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new Filter(e -> {
                        Map.Entry<?, ?> entry = (Map.Entry<?, ?>) e;
                        return predicate.test(entry.getKey(), entry.getValue());
                    })
                    .apply(elements);
        }

        @Override
        public String name() {
            return "filter";
        }

        @Override
        public boolean keepsKeys() {
            return true;
        }
    }

    /** Entry → its key ({@code keys}) or its value. */
    record Side(boolean keys) implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new MapEach(e -> keys ? ((Map.Entry<?, ?>) e).getKey() : ((Map.Entry<?, ?>) e).getValue())
                    .apply(elements);
        }

        @Override
        public String name() {
            return keys ? "keys" : "values";
        }
    }

    /** A slice of a range, {@code [from, to)} as a two-element list → its numbers. */
    record Expand() implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new FlatMap(slice -> {
                        List<?> bounds = (List<?>) slice;
                        return () -> LongStream.range((Long) bounds.get(0), (Long) bounds.get(1))
                                .boxed()
                                .map(Object.class::cast)
                                .iterator();
                    })
                    .apply(elements);
        }

        @Override
        public String name() {
            return "range";
        }
    }

    // --- external sources ---

    /** Keeps the rows that pass {@code filter}: what a source could not apply itself. */
    record Where(io.fginc.legio.dataset.api.Filter filter) implements DatasetPlan.Op {
        @Override
        public Iterator<Object> apply(Iterator<Object> elements) {
            return new Filter(filter::test).apply(elements);
        }

        @Override
        public String name() {
            return "where " + filter;
        }

        @Override
        public boolean keepsKeys() {
            return true;
        }
    }
}
