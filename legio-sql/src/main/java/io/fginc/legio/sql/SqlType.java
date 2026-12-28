package io.fginc.legio.sql;

import java.io.Serializable;
import java.util.Objects;

/**
 * The type of a {@linkplain SqlColumn column}, and the Java values a row may hold for it. Any column may
 * hold {@code null}. A value of another class, or one that does not fit, fails the query: it is never
 * rounded nor cut.
 *
 * <table>
 * <caption>Types and values</caption>
 * <tr><th>Type</th><th>Accepted in a row</th><th>In a result</th></tr>
 * <tr><td>{@link #BOOLEAN}</td><td>{@code Boolean}</td><td>{@code Boolean}</td></tr>
 * <tr><td>{@link #INTEGER}</td><td>any integral number of 32 bits</td><td>{@code Integer}</td></tr>
 * <tr><td>{@link #BIGINT}</td><td>any integral number of 64 bits</td><td>{@code Long}</td></tr>
 * <tr><td>{@link #DOUBLE}</td><td>{@code Double}, {@code Float}</td><td>{@code Double}</td></tr>
 * <tr><td>{@link #decimal}</td><td>any exact number that fits</td><td>{@code BigDecimal}</td></tr>
 * <tr><td>{@link #VARCHAR}</td><td>{@code String}</td><td>{@code String}</td></tr>
 * <tr><td>{@link #DATE}</td><td>{@code LocalDate}</td><td>{@code LocalDate}</td></tr>
 * </table>
 *
 * @param kind      the family of the type
 * @param precision digits of a {@link Kind#DECIMAL}, 0 for the others
 * @param scale     digits after the point of a {@link Kind#DECIMAL}, 0 for the others
 */
public record SqlType(Kind kind, int precision, int scale) implements Serializable {

    /** The families of types. */
    public enum Kind {
        /** {@code TRUE} or {@code FALSE}. */
        BOOLEAN,
        /** Integers of 32 bits. */
        INTEGER,
        /** Integers of 64 bits. */
        BIGINT,
        /** IEEE 754 numbers of 64 bits. */
        DOUBLE,
        /** Exact decimal numbers. */
        DECIMAL,
        /** Text of any length, compared by code point. */
        VARCHAR,
        /** Days, without time nor zone. */
        DATE
    }

    /** Most digits of a {@link #decimal}. */
    public static final int MAX_PRECISION = 38;

    /** {@code TRUE} or {@code FALSE}. */
    public static final SqlType BOOLEAN = new SqlType(Kind.BOOLEAN, 0, 0);
    /** Integers of 32 bits. */
    public static final SqlType INTEGER = new SqlType(Kind.INTEGER, 0, 0);
    /** Integers of 64 bits. */
    public static final SqlType BIGINT = new SqlType(Kind.BIGINT, 0, 0);
    /** IEEE 754 numbers of 64 bits. */
    public static final SqlType DOUBLE = new SqlType(Kind.DOUBLE, 0, 0);
    /** Text of any length, compared by code point. */
    public static final SqlType VARCHAR = new SqlType(Kind.VARCHAR, 0, 0);
    /** Days, without time nor zone. */
    public static final SqlType DATE = new SqlType(Kind.DATE, 0, 0);

    /// Prefer the constants and [#decimal].
    ///
    /// @param kind the family of the type
    /// @param precision digits of a decimal, 0 for the others
    /// @param scale digits after the point of a decimal, 0 for the others
    public SqlType {
        Objects.requireNonNull(kind, "kind");
        if (kind == Kind.DECIMAL
                ? precision < 1 || precision > MAX_PRECISION || scale < 0 || scale > precision
                : precision != 0 || scale != 0) {
            throw new IllegalArgumentException("Not a type: " + kind + "(" + precision + ", " + scale + ")");
        }
    }

    /// Exact numbers of at most `precision` digits, `scale` of them after the point.
    ///
    /// @param precision 1 to [#MAX_PRECISION]
    /// @param scale 0 to `precision`
    /// @return the decimal type
    public static SqlType decimal(int precision, int scale) {
        return new SqlType(Kind.DECIMAL, precision, scale);
    }

    @Override
    public String toString() {
        return kind == Kind.DECIMAL ? "DECIMAL(" + precision + ", " + scale + ")" : kind.name();
    }
}
