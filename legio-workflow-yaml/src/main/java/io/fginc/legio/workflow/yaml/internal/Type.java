package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.csv.CsvType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;
import java.util.stream.Collectors;

/// What a column, a parameter or a formula holds. Any of them can also be null.
public enum Type {
    STRING(CsvType.STRING),
    /// 64 bits. `int` in a file is the same type.
    LONG(CsvType.LONG),
    DOUBLE(CsvType.DOUBLE),
    DECIMAL(CsvType.DECIMAL),
    BOOLEAN(CsvType.BOOLEAN),
    DATE(CsvType.DATE);

    private final CsvType csv;

    Type(CsvType csv) {
        this.csv = csv;
    }

    CsvType csv() {
        return csv;
    }

    public boolean numeric() {
        return this == LONG || this == DOUBLE || this == DECIMAL;
    }

    /// {@return the type of this name in a file, or null}
    public static Type named(String name) {
        if (name.equals("int")) return LONG;
        for (var type : values()) if (type.toString().equals(name)) return type;
        return null;
    }

    public static String names() {
        return Arrays.stream(values()).map(Type::toString).collect(Collectors.joining(", "));
    }

    /// @throws RuntimeException if the text is not of this type
    public Object parse(String text) {
        return switch (this) {
            case STRING -> text;
            case LONG -> Long.valueOf(text.strip());
            case DOUBLE -> Double.valueOf(text.strip());
            case DECIMAL -> new BigDecimal(text.strip());
            case BOOLEAN ->
                switch (text.strip().toLowerCase(Locale.ROOT)) {
                    case "true" -> true;
                    case "false" -> false;
                    default -> throw new IllegalArgumentException("neither true nor false");
                };
            case DATE -> LocalDate.parse(text.strip());
        };
    }

    /// {@return the same value in this type, or null if it would lose something}
    Object of(Object value) {
        return switch (this) {
            case STRING -> value instanceof String ? value : value instanceof UUID ? value.toString() : null;
            case BOOLEAN -> value instanceof Boolean ? value : null;
            case DATE -> value instanceof LocalDate ? value : null;
            case DOUBLE -> value instanceof Double || value instanceof Float ? ((Number) value).doubleValue() : null;
            case DECIMAL -> decimal(value);
            case LONG -> {
                var number = decimal(value);
                try {
                    yield number == null ? null : (Object) number.longValueExact();
                } catch (ArithmeticException notALong) {
                    yield null;
                }
            }
        };
    }

    private static BigDecimal decimal(Object value) {
        return switch (value) {
            case BigDecimal number -> number;
            case BigInteger number -> new BigDecimal(number);
            case Long number -> BigDecimal.valueOf(number);
            case Integer number -> BigDecimal.valueOf(number);
            case Short number -> BigDecimal.valueOf(number);
            case Byte number -> BigDecimal.valueOf(number);
            default -> null;
        };
    }

    /// The name written in a file.
    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
