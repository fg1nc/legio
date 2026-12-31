package io.fginc.legio.workflow.yaml;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.yaml.internal.Column;
import io.fginc.legio.workflow.yaml.internal.Expr;
import io.fginc.legio.workflow.yaml.internal.Type;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class FormulaTest {
    private static final List<Column> COLUMNS = List.of(
            new Column("ville", Type.STRING),
            new Column("montant", Type.DECIMAL),
            new Column("nombre", Type.LONG),
            new Column("taux", Type.DOUBLE),
            new Column("jour", Type.DATE),
            new Column("payé", Type.BOOLEAN),
            new Column("prix unitaire", Type.DECIMAL),
            new Column("vide", Type.STRING));
    private static final Row ROW = Row.of(
            COLUMNS.stream().map(Column::name).toList(),
            "L'Isle",
            new BigDecimal("100.50"),
            7L,
            0.1,
            LocalDate.of(2026, 12, 31),
            true,
            new BigDecimal("2.00"),
            null);
    private static final Values VALUES = new Values(Map.of(
            "day", new Expr.Constant(Type.DATE, LocalDate.of(2026, 12, 31)),
            "seuil", new Expr.Constant(Type.LONG, 100L)));

    private static Object value(String text) {
        return Formula.condition(text, COLUMNS, VALUES).value(ROW);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "montant > 100",
                "montant >= 100.5 and montant <= 100.500",
                "montant > ${seuil}",
                "jour = ${day}",
                "jour >= '2026-12-01' AND jour < '2027-01-01'",
                "ville = 'L''Isle'",
                "ville like 'L_I%'",
                "ville like '%s%e'",
                "ville not like 'l%'",
                "ville in ('Lyon', 'L''Isle')",
                "ville not in ('Lyon', 'Lille')",
                "nombre between 7 and 7",
                "nombre not between 8 and 9",
                "taux = 0.1",
                "nombre + 1 = 8 and nombre - 1 - 1 = 5",
                "2 + 3 * 2 = 8 and (2 + 3) * 2 = 10",
                "nombre / 2 = 3.5",
                "nombre % 4 = 3",
                "-nombre = -7 and - (nombre) < 0",
                "`prix unitaire` * nombre = 14",
                "payé",
                "not payé or true",
                "vide is null and ville is not null",
                "nombre <> 8 and nombre != 9",
                "1e3 = 1000",
                "false or true and true"
            })
    void isTrue(String text) {
        assertEquals(true, value(text), text);
    }

    /// Where SQL does not know.
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
                    vide = 'x'                  |
                    not vide = 'x'              |
                    vide = 'x' or nombre = 7    | true
                    vide = 'x' and nombre = 7   |
                    vide = 'x' and nombre = 8   | false
                    vide in ('a')               |
                    ville in (vide, 'x')        |
                    ville not in (vide, 'x')    |
                    vide like '%'               |
                    """)
    void unknownIsNotFalse(String text, Boolean expected) {
        assertEquals(expected, value(text), text);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
                    montnat > 100          | unknown column 'montnat': did you mean 'montant'?
                    client = 'x'           | unknown column 'client'. Expected one of: ville, montant
                    montant                | it gives a decimal, not a condition
                    montant > '100'        | cannot compare a decimal with a string
                    jour > '31/12/2026'    | '31/12/2026' is not a date such as 2026-12-31
                    ville + 1 = 2          | '+' takes two numbers, not a string and a long
                    montant > 100 && payé  | unexpected '&': write 'and'
                    ville = "Lyon"         | put a text between single quotes
                    ville = null           | write 'is null'
                    montant > ${seil}      | unknown parameter 'seil': did you mean 'seuil'?
                    montant >              | expected a value instead of the end
                    (montant > 1           | expected ) before the end
                    montant > 1 payé       | unexpected 'payé'
                    ville = 'Lyon          | is not closed
                    upper(ville) = 'X'     | unknown function 'upper'
                    montant > 1.2.3        | '1.2.3' is not a number
                    nombre and payé        | 'and' joins conditions, not a long
                    payé is 3              | expected null before '3'
                    """)
    void saysWhatToCorrect(String text, String expected) {
        var refused = assertThrows(IllegalArgumentException.class, () -> value(text));
        assertTrue(refused.getMessage().contains(expected), refused.getMessage());
    }

    @Test
    void whatCannotBeComputedIsAnError() {
        assertThrows(ArithmeticException.class, () -> value("montant / (nombre - 7) > 1"));
        assertThrows(ArithmeticException.class, () -> value("9223372036854775807 + nombre > 1"));
    }

    @Test
    void aFormulaHasALimit() {
        assertThrows(IllegalArgumentException.class, () -> value("(".repeat(5000)));
        assertEquals(true, value("payé" + " and payé".repeat(490)));
        assertEquals(true, value("(".repeat(300) + "payé" + ")".repeat(300)));
    }
}
