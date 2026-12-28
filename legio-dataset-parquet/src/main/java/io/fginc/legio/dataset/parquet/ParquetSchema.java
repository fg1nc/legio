package io.fginc.legio.dataset.parquet;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * The columns of a flat Parquet file, in order: each a name, a {@link ParquetType}, and whether it
 * may hold {@code null}s.
 *
 * <pre>{@code
 * ParquetSchema schema = ParquetSchema.of(
 *         ParquetSchema.required("id", ParquetType.INT64),
 *         ParquetSchema.optional("city", ParquetType.STRING),
 *         ParquetSchema.optionalDecimal("amount", 18, 2));
 * }</pre>
 *
 * @param columns distinct names, at least one
 */
public record ParquetSchema(List<Column> columns) implements Serializable {

    /** A column: {@code nullable} columns are {@code OPTIONAL} in the file, the others {@code REQUIRED}. */
    public record Column(String name, ParquetType type, boolean nullable, int precision, int scale)
            implements Serializable {
        /// Declares a named Parquet column with its type and whether it accepts null values.
        ///
        /// @param name unique column name within this schema
        /// @param type data type of this column
        /// @param nullable whether values of this column can be null
        /// @param precision most digits of a [ParquetType#DECIMAL], 0 for another type
        /// @param scale digits of a [ParquetType#DECIMAL] after the decimal point, 0 for another type
        public Column {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(type, "type");
            boolean valid = type == ParquetType.DECIMAL
                    ? precision > 0 && scale >= 0 && scale <= precision
                    : precision == 0 && scale == 0;
            if (!valid) {
                throw new IllegalArgumentException(
                        "Column " + name + ": " + type + " of precision " + precision + " and scale " + scale);
            }
        }

        /// Declares a column of any type but [ParquetType#DECIMAL], which has a precision and a scale.
        ///
        /// @param name unique column name within this schema
        /// @param type data type of this column
        /// @param nullable whether values of this column can be null
        public Column(String name, ParquetType type, boolean nullable) {
            this(name, type, nullable, 0, 0);
        }
    }

    /// Defines the file's column order. Supply at least one column and use distinct names.
    ///
    /// @param columns distinct names, at least one
    public ParquetSchema {
        columns = List.copyOf(columns);
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("A Parquet schema has at least one column");
        }
        Set<String> names = new HashSet<>();
        for (Column c : columns) {
            if (!names.add(c.name())) {
                throw new IllegalArgumentException("Column " + c.name() + " twice");
            }
        }
    }

    /// These columns, in order.
    ///
    /// @param columns column definitions or names in the required order
    /// @return a schema retaining the specified column order
    public static ParquetSchema of(Column... columns) {
        return new ParquetSchema(List.of(columns));
    }

    /// A column that never holds `null`.
    ///
    /// @param name unique column name within this schema
    /// @param type data type of this column
    /// @return a column that rejects null values
    public static Column required(String name, ParquetType type) {
        return new Column(name, type, false);
    }

    /// A column that may hold `null`.
    ///
    /// @param name unique column name within this schema
    /// @param type data type of this column
    /// @return a column that allows null values
    public static Column optional(String name, ParquetType type) {
        return new Column(name, type, true);
    }

    /// A [ParquetType#DECIMAL] column that never holds `null`.
    ///
    /// @param name unique column name within this schema
    /// @param precision most digits of its values, from 1 to 1000 to be written
    /// @param scale digits after the decimal point, from 0 to `precision`
    /// @return a column that rejects null values
    public static Column requiredDecimal(String name, int precision, int scale) {
        return new Column(name, ParquetType.DECIMAL, false, precision, scale);
    }

    /// A [ParquetType#DECIMAL] column that may hold `null`.
    ///
    /// @param name unique column name within this schema
    /// @param precision most digits of its values, from 1 to 1000 to be written
    /// @param scale digits after the decimal point, from 0 to `precision`
    /// @return a column that allows null values
    public static Column optionalDecimal(String name, int precision, int scale) {
        return new Column(name, ParquetType.DECIMAL, true, precision, scale);
    }

    /// {@return the column names, in order}
    public List<String> names() {
        List<String> names = new ArrayList<>(columns.size());
        columns.forEach(c -> names.add(c.name()));
        return List.copyOf(names);
    }
}
