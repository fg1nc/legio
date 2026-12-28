package io.fginc.legio.dataset.parquet;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.util.Arrays;

/**
 * How the file holds a column: the physical values {@link Plain} encodes and decodes, and what makes them the
 * values of rows.
 *
 * @param physical {@link ParquetType#BINARY} for the byte arrays of a decimal, else a type decoded as it is
 * @param length   the bytes of each value of a fixed-length array, 0 for any other column
 * @param type     the type of the values of rows
 * @param scale    of a {@link ParquetType#DECIMAL}, else 0
 */
record Stored(ParquetType physical, int length, ParquetType type, int scale) {

    /** A column whose physical values are those of rows. */
    static Stored as(ParquetType type) {
        return new Stored(type, 0, type, 0);
    }

    /**
     * How this module writes {@code column}. A decimal takes the smallest of the types the format gives for its
     * precision: {@code INT32} up to 9 digits, {@code INT64} up to 18, else an array of a fixed length.
     */
    static Stored written(ParquetSchema.Column column) {
        return switch (column.type()) {
            case DATE -> new Stored(ParquetType.INT32, 0, ParquetType.DATE, 0);
            case DECIMAL -> {
                int precision = column.precision();
                ParquetType physical =
                        precision <= 9 ? ParquetType.INT32 : precision <= 18 ? ParquetType.INT64 : ParquetType.BINARY;
                yield new Stored(
                        physical,
                        physical == ParquetType.BINARY ? bytes(precision) : 0,
                        ParquetType.DECIMAL,
                        column.scale());
            }
            default -> as(column.type());
        };
    }

    /** The fewest bytes that hold every signed integer of {@code precision} digits. */
    static int bytes(int precision) {
        return BigInteger.TEN.pow(precision).subtract(BigInteger.ONE).bitLength() / 8 + 1;
    }

    /** The physical type's number in the footer. */
    int number() {
        return length > 0 ? Footer.PHYSICAL_FIXED : physical.physical;
    }

    /**
     * The physical value of {@code value}, one of those {@link ParquetType} takes for the type of {@code column}.
     *
     * @throws IllegalArgumentException when it does not fit
     */
    Object physical(ParquetSchema.Column column, Object value) {
        return switch (type) {
            case DATE -> {
                if (!(value instanceof LocalDate date)) {
                    throw type.mismatch(value);
                }
                long day = date.toEpochDay();
                if (day != (int) day) {
                    throw new IllegalArgumentException("DATE cannot hold " + date + ", out of its range");
                }
                yield (int) day;
            }
            case DECIMAL -> {
                BigInteger unscaled = unscaled(column, decimal(value));
                yield switch (physical) {
                    case INT32 -> unscaled.intValueExact();
                    case INT64 -> unscaled.longValueExact();
                    default -> {
                        byte[] shortest = unscaled.toByteArray();
                        byte[] bytes = new byte[length];
                        Arrays.fill(bytes, (byte) (unscaled.signum() < 0 ? -1 : 0));
                        System.arraycopy(shortest, 0, bytes, length - shortest.length, shortest.length);
                        yield bytes;
                    }
                };
            }
            default -> type.coerce(value);
        };
    }

    private BigDecimal decimal(Object value) {
        return switch (value) {
            case BigDecimal d -> d;
            case BigInteger n -> new BigDecimal(n);
            case Long n -> BigDecimal.valueOf(n);
            case Integer n -> BigDecimal.valueOf(n);
            case Short n -> BigDecimal.valueOf(n);
            case Byte n -> BigDecimal.valueOf(n);
            default -> throw type.mismatch(value);
        };
    }

    /** {@code value} times ten to the scale, without computing any power that a value out of range would ask for. */
    private BigInteger unscaled(ParquetSchema.Column column, BigDecimal value) {
        if (value.signum() == 0) {
            return BigInteger.ZERO;
        }
        String why;
        if ((long) value.precision() - value.scale() > column.precision() - scale) {
            why = " because of its digits before the decimal point";
        } else if ((long) value.scale() - scale >= value.precision()) {
            why = " without rounding";
        } else {
            try {
                return value.setScale(scale, RoundingMode.UNNECESSARY).unscaledValue();
            } catch (ArithmeticException e) {
                why = " without rounding";
            }
        }
        // Without the digits, which may be many, or confidential.
        throw new IllegalArgumentException("DECIMAL(" + column.precision() + ", " + scale
                + ") cannot hold a number of precision " + value.precision() + " and scale " + value.scale() + why);
    }

    /** The order of two physical values that statistics follow: for a decimal, that of the numbers. */
    int compare(Object a, Object b) {
        if (type == ParquetType.DECIMAL && physical == ParquetType.BINARY) {
            byte[] x = (byte[]) a;
            byte[] y = (byte[]) b;
            // Two's complement of the same length: the sign is in the first byte.
            return x[0] != y[0] ? Byte.compare(x[0], y[0]) : Arrays.compareUnsigned(x, y);
        }
        return Plain.compare(physical, a, b);
    }

    /** The value in rows of a physical value. */
    Object convert(Object value) throws IOException {
        return switch (type) {
            case DATE -> LocalDate.ofEpochDay((Integer) value);
            case DECIMAL ->
                switch (value) {
                    case Integer n -> BigDecimal.valueOf(n, scale);
                    case Long n -> BigDecimal.valueOf(n, scale);
                    case byte[] bytes when bytes.length > 0 -> new BigDecimal(new BigInteger(bytes), scale);
                    default -> throw new ParquetFormatException("a decimal of no byte");
                };
            default -> value;
        };
    }

    /**
     * The bound statistics give, as a value of rows, or {@code null} when it cannot be trusted. Those of a decimal in
     * bytes never are: writers have ordered them as unsigned bytes, and can cut them short.
     */
    Object bound(byte[] bytes) throws IOException {
        if (type == ParquetType.BINARY || type == ParquetType.DECIMAL && physical == ParquetType.BINARY) {
            return null;
        }
        Object bound = Plain.fromStat(physical, bytes);
        return bound == null ? null : convert(bound);
    }
}
