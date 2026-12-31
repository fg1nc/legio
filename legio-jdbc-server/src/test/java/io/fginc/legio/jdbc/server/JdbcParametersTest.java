package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.sql.SqlType;
import java.math.BigDecimal;
import java.sql.Types;
import java.time.LocalDate;
import java.util.Collections;
import java.util.List;
import org.apache.calcite.avatica.ColumnMetaData.Rep;
import org.apache.calcite.avatica.remote.AvaticaRuntimeException;
import org.apache.calcite.avatica.remote.TypedValue;
import org.junit.jupiter.api.Test;

class JdbcParametersTest {
    private static TypedValue wire(Rep rep, Object value) {
        return TypedValue.fromProto(TypedValue.ofSerial(rep, value).toProto());
    }

    @Test
    void exposesColumnTypesAndDecodesAvaticaValues() {
        var parameters = new JdbcParameters(List.of(
                SqlType.INTEGER,
                SqlType.BIGINT,
                SqlType.decimal(12, 2),
                SqlType.DOUBLE,
                SqlType.VARCHAR,
                SqlType.BOOLEAN,
                SqlType.DATE));
        var metadata = parameters.parameters();
        assertEquals(Types.INTEGER, metadata.getFirst().parameterType);
        assertEquals(Types.DECIMAL, metadata.get(2).parameterType);
        assertEquals(12, metadata.get(2).precision);
        assertEquals(2, metadata.get(2).scale);
        assertTrue(metadata.get(2).signed);
        assertFalse(metadata.get(4).signed);
        assertEquals(java.sql.Date.class.getName(), metadata.getLast().className);
        assertEquals(Collections.nCopies(7, null), parameters.planningValues());

        String text = "'; DROP TABLE t; -- ?";
        var amount = new BigDecimal("15.25");
        assertEquals(
                List.of(23, 42L, amount, 2.5d, text, true, LocalDate.EPOCH.minusDays(1)),
                parameters.bind(List.of(
                        wire(Rep.LONG, 23L),
                        wire(Rep.INTEGER, 42),
                        wire(Rep.NUMBER, amount),
                        wire(Rep.FLOAT, 2.5f),
                        wire(Rep.STRING, text),
                        wire(Rep.BOOLEAN, true),
                        wire(Rep.JAVA_SQL_DATE, -1))));
    }

    @Test
    void distinguishesAnUnsetParameterFromSqlNull() {
        var empty = new JdbcParameters(List.of());
        assertEquals(List.of(), empty.bind(null));
        assertEquals(List.of(), empty.bind(List.of()));
        var one = new JdbcParameters(List.of(SqlType.INTEGER));
        assertEquals(Collections.singletonList(null), one.bind(List.of(TypedValue.EXPLICIT_NULL)));
        assertEquals(
                "07001",
                assertThrows(AvaticaRuntimeException.class, () -> one.bind(null))
                        .getSqlState());
        assertEquals(
                "07001",
                assertThrows(AvaticaRuntimeException.class, () -> one.bind(Collections.singletonList(null)))
                        .getSqlState());
        assertEquals(
                "07001",
                assertThrows(AvaticaRuntimeException.class, () -> empty.bind(List.of(TypedValue.EXPLICIT_NULL)))
                        .getSqlState());
    }

    @Test
    void rejectsWrongWireTypesAndOutOfRangeValuesWithoutEchoingTheValue() {
        var one = new JdbcParameters(List.of(SqlType.INTEGER));
        for (var value : List.of(
                wire(Rep.STRING, "secret"),
                wire(Rep.JAVA_SQL_DATE, 42),
                wire(Rep.LONG, Long.MAX_VALUE),
                wire(Rep.DOUBLE, 3.14))) {
            var failure = assertThrows(AvaticaRuntimeException.class, () -> one.bind(List.of(value)));
            assertEquals("22005", failure.getSqlState());
            assertFalse(failure.getErrorMessage().contains("secret"));
        }
        var floating = new JdbcParameters(List.of(SqlType.DOUBLE));
        assertThrows(
                AvaticaRuntimeException.class,
                () -> floating.bind(List.of(wire(Rep.DOUBLE, Double.NEGATIVE_INFINITY))));
    }
}
