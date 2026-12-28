package io.fginc.legio.query;

import io.fginc.legio.Aggregator;
import java.io.Serial;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The usual {@link Aggregator}s, over an attribute of the entries named as in {@link Predicates}
 * ({@code "price"}, {@code "address.city"}, {@code "__key"}, {@code "this"}). Entries whose
 * attribute is {@code null} are left out, except by {@link #count()}.
 *
 * <pre>{@code
 * long n        = orders.aggregate(Aggregators.count());
 * double total  = orders.aggregate(Aggregators.doubleSum("amount"), Predicates.equal("status", "PAID"));
 * Map<String, Long> perCity = people.aggregate(Aggregators.groupBy("city", Aggregators.count()));
 * }</pre>
 */
public final class Aggregators {

    private Aggregators() {}

    /// The number of matching entries.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @return an aggregation to pass to [io.fginc.legio.LegioMap#aggregate]
    public static <K, V> Aggregator<K, V, ?, Long> count() {
        return new Count<>();
    }

    /// The sum of an integral attribute (`byte`, `short`, `int`, `long`); 0 when nothing matches.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @return an aggregation to pass to [io.fginc.legio.LegioMap#aggregate]
    /// @throws ArithmeticException (from [io.fginc.legio.LegioMap#aggregate]) on overflow, or for a value
    ///                             that is not a whole number: use [#doubleSum]
    public static <K, V> Aggregator<K, V, ?, Long> longSum(String attribute) {
        return new LongSum<>(new AttributePath(attribute));
    }

    /// The sum of a numeric attribute, as a double; 0 when nothing matches.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @return an aggregation to pass to [io.fginc.legio.LegioMap#aggregate]
    public static <K, V> Aggregator<K, V, ?, Double> doubleSum(String attribute) {
        return new DoubleSum<>(new AttributePath(attribute));
    }

    /// The mean of a numeric attribute; `null` when nothing matches.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @return an aggregation to pass to [io.fginc.legio.LegioMap#aggregate]
    public static <K, V> Aggregator<K, V, ?, Double> avg(String attribute) {
        return new Avg<>(new AttributePath(attribute));
    }

    /// The smallest value of the attribute, compared as [Predicates] compare (numbers by value); `null`
    /// when nothing matches.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param <T> type of the selected attribute
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @return an aggregation to pass to [io.fginc.legio.LegioMap#aggregate]
    public static <K, V, T> Aggregator<K, V, ?, T> min(String attribute) {
        return new Extreme<>(new AttributePath(attribute), false);
    }

    /// The greatest value of the attribute, as [#min] compares; `null` when nothing matches.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param <T> type of the selected attribute
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @return an aggregation to pass to [io.fginc.legio.LegioMap#aggregate]
    public static <K, V, T> Aggregator<K, V, ?, T> max(String attribute) {
        return new Extreme<>(new AttributePath(attribute), true);
    }

    /// The distinct values of the attribute, by `equals`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param <T> type of the selected attribute
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @return an aggregation to pass to [io.fginc.legio.LegioMap#aggregate]
    public static <K, V, T> Aggregator<K, V, ?, Set<T>> distinct(String attribute) {
        return new Distinct<>(new AttributePath(attribute));
    }

    /// `downstream` computed per value of `attribute`: a map from each value (by `equals`) to the result
    /// of its entries. Each member sends one accumulation per value and partition: group by an attribute
    /// with a bounded number of values.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param <T> type of the selected attribute
    /// @param <R> result type of the downstream aggregation
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param downstream aggregation to apply separately to each group
    /// @return an aggregation to pass to [io.fginc.legio.LegioMap#aggregate]
    public static <K, V, T, R> Aggregator<K, V, ?, Map<T, R>> groupBy(
            String attribute, Aggregator<? super K, ? super V, ?, R> downstream) {
        return new GroupBy<>(new AttributePath(attribute), Objects.requireNonNull(downstream, "downstream"));
    }

    record Count<K, V>() implements Aggregator<K, V, Long, Long> {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public Long zero() {
            return 0L;
        }

        @Override
        public Long add(Long count, K key, V value) {
            return count + 1;
        }

        @Override
        public Long combine(Long left, Long right) {
            return left + right;
        }

        @Override
        public Long result(Long count) {
            return count;
        }
    }

    record LongSum<K, V>(AttributePath attribute) implements Aggregator<K, V, Long, Long> {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public Long zero() {
            return 0L;
        }

        @Override
        public Long add(Long sum, K key, V value) {
            Object number = attribute.read(key, value);
            if (number == null) {
                return sum;
            }
            if (!(number instanceof Long
                    || number instanceof Integer
                    || number instanceof Short
                    || number instanceof Byte)) {
                throw new ArithmeticException("longSum(\"" + attribute + "\") of a "
                        + number.getClass().getName() + ": use doubleSum");
            }
            return Math.addExact(sum, ((Number) number).longValue());
        }

        @Override
        public Long combine(Long left, Long right) {
            return Math.addExact(left, right);
        }

        @Override
        public Long result(Long sum) {
            return sum;
        }
    }

    record DoubleSum<K, V>(AttributePath attribute) implements Aggregator<K, V, Double, Double> {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public Double zero() {
            return 0.0;
        }

        @Override
        public Double add(Double sum, K key, V value) {
            Object number = attribute.read(key, value);
            return number == null ? sum : sum + number(attribute, number);
        }

        @Override
        public Double combine(Double left, Double right) {
            return left + right;
        }

        @Override
        public Double result(Double sum) {
            return sum;
        }
    }

    /** Accumulates [sum, count]. */
    record Avg<K, V>(AttributePath attribute) implements Aggregator<K, V, List<Number>, Double> {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public List<Number> zero() {
            return List.of(0.0, 0L);
        }

        @Override
        public List<Number> add(List<Number> sumAndCount, K key, V value) {
            Object number = attribute.read(key, value);
            if (number == null) {
                return sumAndCount;
            }
            return List.of(
                    sumAndCount.get(0).doubleValue() + number(attribute, number),
                    sumAndCount.get(1).longValue() + 1);
        }

        @Override
        public List<Number> combine(List<Number> left, List<Number> right) {
            return List.of(
                    left.get(0).doubleValue() + right.get(0).doubleValue(),
                    left.get(1).longValue() + right.get(1).longValue());
        }

        @Override
        public Double result(List<Number> sumAndCount) {
            long count = sumAndCount.get(1).longValue();
            return count == 0 ? null : sumAndCount.get(0).doubleValue() / count;
        }
    }

    /** Accumulates the value kept so far: an empty list, or a list of one. */
    record Extreme<K, V, T>(AttributePath attribute, boolean greatest) implements Aggregator<K, V, List<Object>, T> {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public List<Object> zero() {
            return List.of();
        }

        @Override
        public List<Object> add(List<Object> kept, K key, V value) {
            Object candidate = attribute.read(key, value);
            return candidate == null ? kept : combine(kept, List.of(candidate));
        }

        @Override
        public List<Object> combine(List<Object> left, List<Object> right) {
            if (left.isEmpty() || right.isEmpty()) {
                return left.isEmpty() ? right : left;
            }
            int order = Attributes.ORDER.compare(
                    Attributes.canonical(left.getFirst()), Attributes.canonical(right.getFirst()));
            return (greatest ? order >= 0 : order <= 0) ? left : right;
        }

        @Override
        @SuppressWarnings("unchecked")
        public T result(List<Object> kept) {
            return kept.isEmpty() ? null : (T) kept.getFirst();
        }
    }

    record Distinct<K, V, T>(AttributePath attribute) implements Aggregator<K, V, Set<Object>, Set<T>> {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public Set<Object> zero() {
            return new LinkedHashSet<>();
        }

        @Override
        public Set<Object> add(Set<Object> values, K key, V value) {
            Object v = attribute.read(key, value);
            if (v != null) {
                values.add(v);
            }
            return values;
        }

        @Override
        public Set<Object> combine(Set<Object> left, Set<Object> right) {
            Set<Object> all = new LinkedHashSet<>(left);
            all.addAll(right);
            return all;
        }

        @Override
        @SuppressWarnings("unchecked")
        public Set<T> result(Set<Object> values) {
            return (Set<T>) Collections.unmodifiableSet(values);
        }
    }

    /** Accumulates the downstream accumulation of each group. */
    record GroupBy<K, V, T, R>(AttributePath attribute, Aggregator<? super K, ? super V, ?, R> downstream)
            implements Aggregator<K, V, Map<Object, Object>, Map<T, R>> {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public Map<Object, Object> zero() {
            return new LinkedHashMap<>();
        }

        @Override
        public Map<Object, Object> add(Map<Object, Object> groups, K key, V value) throws Exception {
            Object group = attribute.read(key, value);
            if (group != null) {
                Object accumulation = groups.containsKey(group) ? groups.get(group) : inner().zero();
                groups.put(group, inner().add(accumulation, key, value));
            }
            return groups;
        }

        @Override
        public Map<Object, Object> combine(Map<Object, Object> left, Map<Object, Object> right) {
            Map<Object, Object> all = new LinkedHashMap<>(left);
            right.forEach((group, accumulation) -> all.merge(group, accumulation, (a, b) -> inner().combine(a, b)));
            return all;
        }

        @Override
        @SuppressWarnings("unchecked")
        public Map<T, R> result(Map<Object, Object> groups) {
            Map<T, R> results = new LinkedHashMap<>();
            groups.forEach((group, accumulation) -> results.put((T) group, (R) inner().result(accumulation)));
            return Collections.unmodifiableMap(results);
        }

        @SuppressWarnings("unchecked")
        private Aggregator<Object, Object, Object, Object> inner() {
            return (Aggregator<Object, Object, Object, Object>) (Aggregator<?, ?, ?, ?>) downstream;
        }
    }

    private static double number(AttributePath attribute, Object value) {
        if (!(value instanceof Number number)) {
            throw new IllegalArgumentException(
                    "Attribute " + attribute + " is a " + value.getClass().getName() + ", not a number");
        }
        return number.doubleValue();
    }
}
