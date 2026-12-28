package io.fginc.legio.dataset.parquet;

/**
 * The types of the columns of a Parquet file, and their Java values.
 */
public enum ParquetType {
    /** {@code BOOLEAN}: {@link Boolean}. */
    BOOLEAN(0),
    /** {@code INT32}: {@link Integer}. */
    INT32(1),
    /** {@code INT64}: {@link Long}. */
    INT64(2),
    /** {@code FLOAT}: {@link Float}. */
    FLOAT(4),
    /** {@code DOUBLE}: {@link Double}. */
    DOUBLE(5),
    /** {@code BYTE_ARRAY} annotated as a UTF-8 string: {@link String}. */
    STRING(6),
    /** {@code BYTE_ARRAY}: {@code byte[]}. */
    BINARY(6),
    /** {@code INT32} annotated as a date: {@link java.time.LocalDate}, up to the year 5,881,580. */
    DATE(1),
    /**
     * {@code INT32}, {@code INT64}, {@code BYTE_ARRAY} or {@code FIXED_LEN_BYTE_ARRAY} annotated as a decimal:
     * {@link java.math.BigDecimal}, with the scale of its column. Any exact number is written, when it fits the
     * precision and the scale without rounding.
     */
    DECIMAL(-1);

    /** The physical type's number in the footer; -1 for a type held in several ways. */
    final int physical;

    ParquetType(int physical) {
        this.physical = physical;
    }

    /**
     * {@code value} as this type's Java value: any integral number for the integer types (checked
     * for {@link #INT32}), any number for the floating ones, any text for {@link #STRING}. Not for
     * {@link #DATE} and {@link #DECIMAL}, whose values {@link Stored#physical} converts.
     *
     * @throws IllegalArgumentException when it does not fit
     */
    Object coerce(Object value) {
        return switch (this) {
            case BOOLEAN -> {
                if (value instanceof Boolean b) {
                    yield b;
                }
                throw mismatch(value);
            }
            case INT32 -> {
                if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
                    yield ((Number) value).intValue();
                }
                if (value instanceof Long l && l == l.intValue()) {
                    yield l.intValue();
                }
                throw mismatch(value);
            }
            case INT64 -> {
                if (value instanceof Long
                        || value instanceof Integer
                        || value instanceof Short
                        || value instanceof Byte) {
                    yield ((Number) value).longValue();
                }
                throw mismatch(value);
            }
            case FLOAT -> {
                if (value instanceof Number n) {
                    yield n.floatValue();
                }
                throw mismatch(value);
            }
            case DOUBLE -> {
                if (value instanceof Number n) {
                    yield n.doubleValue();
                }
                throw mismatch(value);
            }
            case STRING -> {
                if (value instanceof CharSequence s) {
                    yield s.toString();
                }
                throw mismatch(value);
            }
            case BINARY -> {
                if (value instanceof byte[] b) {
                    yield b;
                }
                throw mismatch(value);
            }
            case DATE, DECIMAL -> throw new IllegalStateException(name());
        };
    }

    /** @throws IllegalArgumentException when a column of {@code schema} has more digits than this module reads */
    static void checkWritable(ParquetSchema schema) {
        for (ParquetSchema.Column column : schema.columns()) {
            if (column.precision() > Footer.MAX_PRECISION) {
                throw new IllegalArgumentException("Column " + column.name() + ": a DECIMAL of precision "
                        + column.precision() + ", the most is " + Footer.MAX_PRECISION);
            }
        }
    }

    IllegalArgumentException mismatch(Object value) {
        return new IllegalArgumentException(
                "A " + name() + " column cannot hold " + value.getClass().getName() + " " + value);
    }
}
