package io.fginc.legio.query;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Comparator;
import java.util.Objects;

/**
 * Compares attribute values the same way everywhere, so that an index and a scan always agree.
 *
 * <p>Numbers compare by their numeric value whatever their class ({@code 3}, {@code 3L} and
 * {@code 3.0} are equal); other values by their natural order when both have the same class.
 * Values of different kinds never match each other ({@link #compare} gives {@code null}); the index
 * order ({@link #ORDER}) sorts them by kind.
 *
 * <p>A condition compares the attribute with its constant by {@link #match}: exactly, except a
 * {@code double} attribute against a decimal constant that no {@code double} holds (such as
 * {@code new BigDecimal("0.1")}). That constant is first rounded to the nearest {@code double}, as
 * {@link Double#parseDouble} does, so {@code amount = 0.1} finds the {@code double} written
 * {@code 0.1}, as Java's {@code ==} would. {@code long}, {@code BigDecimal} and other attributes stay
 * exact: {@code 9007199254740993L} matches {@code 9007199254740993.0} only, and
 * {@code BigDecimal("1.10")} matches {@code 1.1}. A {@code float} is widened to {@code double} first,
 * as in Java ({@code 0.1f} does not equal {@code 0.1}). A {@code long} against a {@code double}
 * constant compares exactly, unlike Java, which rounds the {@code long}. The canonical form decides:
 * a {@code double} holding a whole {@code long} is compared as that integer, exactly, and a
 * {@code BigDecimal} that a {@code double} holds exactly as that {@code double}. Both only differ
 * from a {@code double} comparison for constants of more than 15 significant digits.
 */
final class Attributes {

    /** Total order of canonical values: by kind first, then by value. */
    static final Comparator<Object> ORDER = Attributes::compareAny;

    private Attributes() {}

    /**
     * The form an attribute value is compared and indexed in: integral numbers as {@link Long},
     * other numbers as {@link Double} unless they hold a whole {@code long}, and as
     * {@link BigDecimal} when a double would round them; other values as they are.
     */
    static Object canonical(Object value) {
        return switch (value) {
            case null -> null;
            case Long l -> l;
            case Integer i -> (long) i;
            case Short s -> (long) s;
            case Byte b -> (long) b;
            case Double d -> whole(d);
            case Float f -> whole(f.doubleValue());
            case BigInteger b -> canonical(new BigDecimal(b));
            case BigDecimal b -> big(b);
            // Hash keys must follow the same numeric comparison as a scan, even for
            // Number implementations with identity equality such as AtomicLong.
            case Number n -> {
                try {
                    yield big(decimal(n));
                } catch (NumberFormatException unsupported) {
                    // A custom Number may have no decimal representation.
                    yield n;
                }
            }
            default -> value;
        };
    }

    /**
     * Compares two canonical values of the same kind; {@code null} when they cannot be compared
     * (a {@code null}, different kinds, or values without a natural order).
     */
    static Integer compare(Object a, Object b) {
        if (a == null || b == null) {
            return null;
        }
        if (a instanceof Number x && b instanceof Number y) {
            return compareNumbers(x, y);
        }
        if (a.getClass() != b.getClass() || !(a instanceof Comparable<?>)) {
            return null;
        }
        @SuppressWarnings("unchecked")
        Comparable<Object> comparable = (Comparable<Object>) a;
        return comparable.compareTo(b);
    }

    /**
     * Compares a canonical attribute with the canonical constant of a condition; {@code null} when
     * they cannot be compared. A {@code double} attribute meets a decimal constant at its nearest
     * {@code double}; everything else as {@link #compare}.
     */
    static Integer match(Object actual, Object constant) {
        if (actual instanceof Double d && nearestDouble(constant) instanceof Double rounded) {
            return compareNumbers(d, rounded);
        }
        return compare(actual, constant);
    }

    /** Whether a canonical attribute equals the canonical constant of a condition, as {@link #match}. */
    static boolean matches(Object actual, Object constant) {
        Integer order = actual instanceof Number && constant instanceof Number ? match(actual, constant) : null;
        return order != null ? order == 0 : Objects.equals(actual, constant);
    }

    /**
     * The value a canonical decimal constant takes against a {@code double} attribute when no
     * {@code double} holds it exactly: its nearest {@code double}, unless that is a whole
     * {@code long} (a {@code double} attribute holding one is canonically a {@link Long}); otherwise
     * {@code null}.
     */
    static Double nearestDouble(Object constant) {
        return constant instanceof BigDecimal b && canonical(b.doubleValue()) instanceof Double d ? d : null;
    }

    private static int compareAny(Object a, Object b) {
        Integer byValue = compare(a, b);
        return byValue != null ? byValue : kind(a).compareTo(kind(b));
    }

    private static String kind(Object value) {
        return value instanceof Number ? "java.lang.Number" : value.getClass().getName();
    }

    private static int compareNumbers(Number a, Number b) {
        if (a instanceof Long x && b instanceof Long y) {
            return Long.compare(x, y);
        }
        if (!finite(a) || !finite(b)) {
            return Double.compare(a.doubleValue(), b.doubleValue());
        }
        return decimal(a).compareTo(decimal(b));
    }

    private static boolean finite(Number n) {
        return !(n instanceof Double d) || Double.isFinite(d);
    }

    private static BigDecimal decimal(Number n) {
        return switch (n) {
            case BigDecimal b -> b;
            case Long l -> BigDecimal.valueOf(l);
            case Double d -> new BigDecimal(d);
            default -> new BigDecimal(n.toString());
        };
    }

    private static Object whole(double d) {
        return d == Math.rint(d) && d >= -0x1p63 && d < 0x1p63 ? (Object) (long) d : (Object) d;
    }

    private static Object big(BigDecimal b) {
        try {
            return b.longValueExact();
        } catch (ArithmeticException e) {
            double d = b.doubleValue();
            return Double.isFinite(d) && new BigDecimal(d).compareTo(b) == 0 ? (Object) d : b.stripTrailingZeros();
        }
    }
}
