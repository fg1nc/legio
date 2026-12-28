package io.fginc.legio.dataset.jdbc;

import io.fginc.legio.dataset.api.Filter;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.regex.Pattern;

/**
 * What of an application goes into a statement: names are checked, and constants always go through parameters
 * ({@code ?}), so that nothing it passes can change the statement. {@link Relation} quotes the names the database gives.
 */
final class Sql {

    /** A name, optionally qualified ({@code schema.table}). */
    private static final Pattern NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*(\\.[A-Za-z_][A-Za-z0-9_$]*)*");

    private Sql() {}

    /** Whether {@code name} can be written into a statement as it is. */
    static boolean isName(String name) {
        return name != null && NAME.matcher(name).matches();
    }

    /** @throws IllegalArgumentException when {@code name} is not a plain SQL name */
    static String name(String name) {
        if (!isName(name)) {
            throw new IllegalArgumentException("Not a plain SQL name: " + name);
        }
        return name;
    }

    /**
     * Whether {@link Conditions} can give at least a part of {@code filter} to the database: plain column names, constants
     * JDBC binds, no order of texts.
     */
    static boolean supports(Filter filter) {
        return useful(filter.withoutNot());
    }

    private static boolean useful(Filter filter) {
        return switch (filter) {
            case Filter.Compare(String column, Filter.Op op, Object value) ->
                isName(column) && bindable(value) && (op == Filter.Op.EQ || !(value instanceof String));
            case Filter.IsNull(String column, boolean negated) -> isName(column);
            case Filter.And(List<Filter> filters) -> filters.stream().anyMatch(Sql::useful);
            case Filter.Or(List<Filter> filters) -> filters.stream().allMatch(Sql::useful);
            case Filter.Not(Filter inner) -> false;
        };
    }

    private static boolean bindable(Object value) {
        return value instanceof String
                || value instanceof Integer
                || value instanceof Long
                || value instanceof Short
                || value instanceof Byte
                || value instanceof Double
                || value instanceof Float
                || value instanceof BigDecimal
                || value instanceof Boolean
                || value instanceof LocalDate
                || value instanceof LocalDateTime
                || value instanceof LocalTime
                || value instanceof OffsetDateTime;
    }
}
