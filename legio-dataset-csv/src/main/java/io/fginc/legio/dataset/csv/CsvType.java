package io.fginc.legio.dataset.csv;

import java.math.BigDecimal;
import java.time.LocalDate;

/** How a {@link CsvSource} turns the text of a column into a value. An empty field is {@code null}. */
public enum CsvType {
    /** The text as it is: {@link String}. */
    STRING,
    /** {@link Integer}. */
    INT,
    /** {@link Long}. */
    LONG,
    /** {@link Double}. */
    DOUBLE,
    /** {@link BigDecimal}. */
    DECIMAL,
    /** {@link Boolean}: {@code true} or {@code false}, ignoring case. */
    BOOLEAN,
    /** {@link LocalDate}, as {@code 2024-12-31}. */
    DATE;

    /**
     * The value of {@code text}, trimmed for every type but {@link #STRING}.
     *
     * @throws IllegalArgumentException when the text is not of this type
     */
    Object parse(String text) {
        if (this == STRING) {
            return text;
        }
        String t = text.strip();
        try {
            return switch (this) {
                case STRING -> text;
                case INT -> Integer.valueOf(t);
                case LONG -> Long.valueOf(t);
                case DOUBLE -> Double.valueOf(t);
                case DECIMAL -> new BigDecimal(t);
                case BOOLEAN -> {
                    if (t.equalsIgnoreCase("true") || t.equalsIgnoreCase("false")) {
                        yield Boolean.valueOf(t);
                    }
                    throw new IllegalArgumentException("not a boolean");
                }
                case DATE -> LocalDate.parse(t);
            };
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("'" + text + "' is not " + name(), e);
        }
    }
}
