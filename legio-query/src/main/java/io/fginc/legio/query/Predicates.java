package io.fginc.legio.query;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.MapConfig;
import java.io.Serial;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Conditions on named attributes of the entries, which the members can answer from an index
 * ({@link MapConfig.Builder#index}) instead of testing every entry.
 *
 * <pre>{@code
 * import static io.fginc.legio.query.Predicates.*;
 *
 * people.values(equal("city", "Paris"));                        // hash or sorted index on "city"
 * people.values(and(equal("city", "Paris"), between("age", 18, 30)));
 * people.keySet(or(in("city", "Lyon", "Lille"), greaterThan("age", 90)));
 * }</pre>
 *
 * <p>An attribute is named by a path (see {@link MapConfig.Builder#index}): a record component, a
 * getter, a public field or a {@link java.util.Map} key of the value, {@code "__key"} for the key.
 * Numbers compare by value whatever their type ({@code 30} matches {@code 30L} and {@code 30.0}),
 * exactly, except a {@code double} attribute against a decimal constant that no {@code double} holds:
 * the constant is rounded to the nearest {@code double} first, as Java's {@code ==} and {@code <}
 * would see it ({@code equal("amount", new BigDecimal("0.1"))} matches the {@code double} {@code 0.1};
 * a {@code BigDecimal} or {@code long} attribute is still compared exactly). A {@code float} is widened
 * to {@code double}, and a {@code long} meets a {@code double} constant exactly, without rounding.
 * Other values by their natural order ({@link Comparable}), only against values of the same class.
 * An attribute that is {@code null}, or of another kind than the constant, matches no {@code equal},
 * {@code in} or range condition (and so matches {@code not(...)} of one).
 *
 * <p>Constants travel with the condition by Java serialization: use JDK values (numbers, strings,
 * dates, enums) or {@link Serializable} ones.
 */
public final class Predicates {

    private Predicates() {}

    /// Every entry.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> all() {
        return cast(new All());
    }

    /// The attribute equals `value`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param value constant to compare with the attribute
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> equal(String attribute, Object value) {
        return cast(new In(new AttributePath(attribute), List.of(constant(value))));
    }

    /// The attribute is not `null` and differs from `value`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param value constant to compare with the attribute
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> notEqual(String attribute, Object value) {
        AttributePath path = new AttributePath(attribute);
        return cast(new And(List.of(new Not(new In(path, List.of(constant(value)))), new Present(path))));
    }

    /// The attribute equals one of `values`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param values candidate values for the membership test
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> in(String attribute, Object... values) {
        List<Serializable> constants = new ArrayList<>(values.length);
        for (Object value : values) {
            constants.add(constant(value));
        }
        return cast(new In(new AttributePath(attribute), List.copyOf(constants)));
    }

    /// The attribute is greater than `value`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param value constant to compare with the attribute
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> greaterThan(String attribute, Object value) {
        return cast(new Range(new AttributePath(attribute), constant(value), false, null, false));
    }

    /// The attribute is greater than or equal to `value`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param value constant to compare with the attribute
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> greaterOrEqual(String attribute, Object value) {
        return cast(new Range(new AttributePath(attribute), constant(value), true, null, false));
    }

    /// The attribute is less than `value`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param value constant to compare with the attribute
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> lessThan(String attribute, Object value) {
        return cast(new Range(new AttributePath(attribute), null, false, constant(value), false));
    }

    /// The attribute is less than or equal to `value`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param value constant to compare with the attribute
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> lessOrEqual(String attribute, Object value) {
        return cast(new Range(new AttributePath(attribute), null, false, constant(value), true));
    }

    /// `from <= attribute <= to`.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param attribute path of the attribute to read on the member holding each entry
    /// @param from inclusive lower bound
    /// @param to inclusive upper bound
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> between(String attribute, Object from, Object to) {
        return cast(new Range(new AttributePath(attribute), constant(from), true, constant(to), true));
    }

    /// Every condition holds; a member uses the index of each one it can and intersects them.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param predicates conditions to combine
    /// @return a predicate evaluated on the members holding the entries
    @SafeVarargs
    public static <K, V> EntryPredicate<K, V> and(EntryPredicate<K, V>... predicates) {
        List<EntryPredicate<?, ?>> all = new ArrayList<>(predicates.length);
        for (EntryPredicate<K, V> p : predicates) {
            all.add(Objects.requireNonNull(p, "predicate"));
        }
        return cast(new And(nonEmpty(all)));
    }

    /// At least one condition holds; an index serves it only when one serves every condition.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param predicates conditions to combine
    /// @return a predicate evaluated on the members holding the entries
    @SafeVarargs
    public static <K, V> EntryPredicate<K, V> or(EntryPredicate<K, V>... predicates) {
        List<EntryPredicate<?, ?>> all = new ArrayList<>(predicates.length);
        for (EntryPredicate<K, V> p : predicates) {
            all.add(Objects.requireNonNull(p, "predicate"));
        }
        return cast(new Or(nonEmpty(all)));
    }

    /// The condition does not hold; always a scan.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param predicate condition to negate
    /// @return a predicate evaluated on the members holding the entries
    public static <K, V> EntryPredicate<K, V> not(EntryPredicate<K, V> predicate) {
        return cast(new Not(Objects.requireNonNull(predicate, "predicate")));
    }

    private static List<EntryPredicate<?, ?>> nonEmpty(List<EntryPredicate<?, ?>> predicates) {
        if (predicates.isEmpty()) {
            throw new IllegalArgumentException("No predicate");
        }
        return List.copyOf(predicates);
    }

    private static Serializable constant(Object value) {
        Objects.requireNonNull(value, "value: null never matches; use not(...) of a condition");
        if (!(Attributes.canonical(value) instanceof Serializable serializable)) {
            throw new IllegalArgumentException(
                    "A constant travels with the predicate: " + value.getClass().getName() + " is not Serializable");
        }
        return serializable;
    }

    @SuppressWarnings("unchecked")
    private static <K, V> EntryPredicate<K, V> cast(Condition condition) {
        return (EntryPredicate<K, V>) (EntryPredicate<?, ?>) condition;
    }

    /** A condition built here: the members know its structure and may answer it from an index. */
    sealed interface Condition extends EntryPredicate<Object, Object> permits All, In, Range, And, Or, Not, Present {}

    /** Every entry. */
    record All() implements Condition {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Object key, Object value) {
            return true;
        }
    }

    /** The attribute equals one of the canonical {@code values}. */
    record In(AttributePath attribute, List<Serializable> values) implements Condition {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Object key, Object value) {
            Object actual = Attributes.canonical(attribute.read(key, value));
            if (actual == null) {
                return false;
            }
            for (Object candidate : values) {
                if (Attributes.matches(actual, candidate)) {
                    return true;
                }
            }
            return false;
        }
    }

    /** The attribute is within canonical bounds; a {@code null} bound is open. */
    record Range(
            AttributePath attribute, Serializable from, boolean fromInclusive, Serializable to, boolean toInclusive)
            implements Condition {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Object key, Object value) {
            Object actual = Attributes.canonical(attribute.read(key, value));
            if (actual == null) {
                return false;
            }
            if (from != null) {
                Integer order = Attributes.match(actual, from);
                if (order == null || order < 0 || (order == 0 && !fromInclusive)) {
                    return false;
                }
            }
            if (to != null) {
                Integer order = Attributes.match(actual, to);
                return order != null && (order < 0 || (order == 0 && toInclusive));
            }
            return true;
        }
    }

    /** The attribute is not {@code null}. */
    record Present(AttributePath attribute) implements Condition {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Object key, Object value) {
            return attribute.read(key, value) != null;
        }
    }

    record And(List<EntryPredicate<?, ?>> predicates) implements Condition {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Object key, Object value) throws Exception {
            for (EntryPredicate<?, ?> p : predicates) {
                if (!Predicates.test(p, key, value)) {
                    return false;
                }
            }
            return true;
        }
    }

    record Or(List<EntryPredicate<?, ?>> predicates) implements Condition {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Object key, Object value) throws Exception {
            for (EntryPredicate<?, ?> p : predicates) {
                if (Predicates.test(p, key, value)) {
                    return true;
                }
            }
            return false;
        }
    }

    record Not(EntryPredicate<?, ?> predicate) implements Condition {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Object key, Object value) throws Exception {
            return !Predicates.test(predicate, key, value);
        }
    }

    @SuppressWarnings("unchecked")
    static boolean test(EntryPredicate<?, ?> predicate, Object key, Object value) throws Exception {
        return ((EntryPredicate<Object, Object>) predicate).test(key, value);
    }

    /// A path restricted to maps and record components. Use the same path for indexes and projections.
    ///
    /// @param name name of the data attribute
    /// @return a path for querying record components or map keys
    /// @throws IllegalArgumentException if the field path is invalid or longer than 256 characters
    public static String dataPath(String name) {
        if (name.length() > 256 || !name.matches("[a-zA-Z_][a-zA-Z_0-9]*(\\.[a-zA-Z_][a-zA-Z_0-9]*)*"))
            throw new IllegalArgumentException("Invalid field path");
        return switch (name) {
            case "__key", "this" -> name;
            default -> "@" + name;
        };
    }

    private static final Pattern TERM = Pattern.compile("([\\w.]+)\\s*(>=|<=|!=|=|<|>)\\s*(?:'([^']*)'|([^\\s']+))");
    private static final Pattern JOIN = Pattern.compile("\\s+(and|or)\\s+", Pattern.CASE_INSENSITIVE);

    /// The condition written as text, in the syntax clients use: up to 32 comparisons `attribute op constant`
    /// (`=`, `!=`, `<`, `<=`, `>`, `>=`) joined by `and` and `or`, `and` first; `*` for every entry. Attributes
    /// are [data paths][#dataPath], `__key` the key and `this` the value: no method is called. A constant in
    /// quotes is text; without quotes, `true`, `false` and numbers have their type.
    ///
    /// @param <K> input key type
    /// @param <V> input value type
    /// @param expression at most 4096 characters, such as `city = 'Paris' and age >= 18`
    /// @return a predicate evaluated on the members holding the entries
    /// @throws IllegalArgumentException if the text is not such a condition
    public static <K, V> EntryPredicate<K, V> where(String expression) {
        if (expression == null || expression.length() > 4096)
            throw new IllegalArgumentException("Missing or long predicate");
        String s = expression.strip();
        if (s.equals("*")) return all();
        var term = TERM.matcher(s);
        var join = JOIN.matcher(s);
        EntryPredicate<K, V> or = null, and = null;
        int at = 0;
        for (int i = 0; i < 32; i++) {
            if (!term.region(at, s.length()).lookingAt()) break;
            String path = dataPath(term.group(1));
            Object v = term.group(3) != null ? term.group(3) : literal(term.group(4));
            EntryPredicate<K, V> next = switch (term.group(2)) {
                case "=" -> equal(path, v);
                case "!=" -> notEqual(path, v);
                case ">" -> greaterThan(path, v);
                case ">=" -> greaterOrEqual(path, v);
                case "<" -> lessThan(path, v);
                case "<=" -> lessOrEqual(path, v);
                default -> throw new IllegalArgumentException("Invalid comparison");
            };
            and = and == null ? next : and(and, next);
            if (term.end() == s.length()) return or == null ? and : or(or, and);
            if (!join.region(term.end(), s.length()).lookingAt()) break;
            if (join.group(1).equalsIgnoreCase("or")) {
                or = or == null ? and : or(or, and);
                and = null;
            }
            at = join.end();
        }
        throw new IllegalArgumentException("Expected up to 32 comparisons separated by and/or");
    }

    private static Object literal(String s) {
        if (s.equals("true") || s.equals("false")) return Boolean.valueOf(s);
        if (s.matches("-?[0-9]+")) return Long.valueOf(s);
        if (s.matches("-?[0-9]+\\.[0-9]+")) return new BigDecimal(s);
        return s;
    }
}
