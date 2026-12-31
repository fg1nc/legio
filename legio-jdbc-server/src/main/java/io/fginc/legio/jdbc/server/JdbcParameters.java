package io.fginc.legio.jdbc.server;

import io.fginc.legio.sql.LegioSql;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlType;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.calcite.avatica.AvaticaParameter;
import org.apache.calcite.avatica.remote.TypedValue;

/** Immutable description of the markers. Each execution binds a new list, never SQL text. */
record JdbcParameters(List<SqlType> types) {
    JdbcParameters {
        types = List.copyOf(types);
    }

    static JdbcParameters prepare(String text, LegioSql sql) {
        return new JdbcParameters(sql.parameterTypes(text));
    }

    List<AvaticaParameter> parameters() {
        var parameters = new ArrayList<AvaticaParameter>(types.size());
        for (int i = 0; i < types.size(); i++) {
            String name = "p" + (i + 1);
            var column = ReadMeta.column(i, new SqlColumn(name, types.get(i)));
            parameters.add(new AvaticaParameter(
                    column.signed,
                    column.precision,
                    column.scale,
                    column.type.id,
                    column.type.name,
                    column.columnClassName,
                    name));
        }
        return List.copyOf(parameters);
    }

    // Markers are confined to filters. NULL cannot affect the schema of the result.
    List<Object> planningValues() {
        return Collections.nCopies(types.size(), null);
    }

    List<Object> bind(List<TypedValue> values) {
        int count = values == null ? 0 : values.size();
        if (count != types.size()) {
            throw ReadMeta.error("07001", "Expected " + types.size() + " parameters, received " + count);
        }
        List<Object> bound = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            TypedValue value = values.get(i);
            if (value == null) {
                throw ReadMeta.error("07001", "Unbound parameter " + (i + 1));
            }
            bound.add(value.value == null ? null : convert(value, types.get(i), i + 1));
        }
        return Collections.unmodifiableList(bound);
    }

    private static Object convert(TypedValue value, SqlType type, int position) {
        // Avatica represents DATE and TIME as integers, and binary data as base64 text.
        // Look at the wire type before considering the Java representation.
        switch (value.type) {
            case BYTE, SHORT, INTEGER, LONG -> {
                long n = ((Number) value.value).longValue();
                if (type.equals(SqlType.INTEGER) && n == (int) n) {
                    return (int) n;
                }
                if (type.equals(SqlType.BIGINT)) {
                    return n;
                }
                if (type.kind() == SqlType.Kind.DECIMAL) {
                    return BigDecimal.valueOf(n);
                }
            }
            case FLOAT, DOUBLE -> {
                double n = ((Number) value.value).doubleValue();
                if (type.equals(SqlType.DOUBLE) && Double.isFinite(n)) {
                    return n;
                }
            }
            case NUMBER -> {
                if (type.kind() == SqlType.Kind.DECIMAL) {
                    return value.toLocal();
                }
            }
            case JAVA_SQL_DATE -> {
                if (type.equals(SqlType.DATE)) {
                    return LocalDate.ofEpochDay((Integer) value.value);
                }
            }
            case STRING -> {
                if (type.equals(SqlType.VARCHAR)) {
                    return value.value;
                }
            }
            case BOOLEAN -> {
                if (type.equals(SqlType.BOOLEAN)) {
                    return value.value;
                }
            }
            default -> {}
        }
        throw ReadMeta.error("22005", "Parameter " + position + " requires " + type);
    }
}
