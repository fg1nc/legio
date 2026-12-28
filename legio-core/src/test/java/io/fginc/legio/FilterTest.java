package io.fginc.legio;

import static io.fginc.legio.dataset.api.Filter.and;
import static io.fginc.legio.dataset.api.Filter.eq;
import static io.fginc.legio.dataset.api.Filter.ge;
import static io.fginc.legio.dataset.api.Filter.gt;
import static io.fginc.legio.dataset.api.Filter.isNotNull;
import static io.fginc.legio.dataset.api.Filter.isNull;
import static io.fginc.legio.dataset.api.Filter.le;
import static io.fginc.legio.dataset.api.Filter.lt;
import static io.fginc.legio.dataset.api.Filter.ne;
import static io.fginc.legio.dataset.api.Filter.not;
import static io.fginc.legio.dataset.api.Filter.or;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class FilterTest {

    private static final List<String> COLUMNS = List.of("id", "city", "amount");
    private static final Row LYON = Row.of(COLUMNS, 7, "Lyon", 12.5);
    private static final Row UNKNOWN = Row.of(COLUMNS, 8, null, null);

    @Test
    void comparisonsReadTheColumnByName() {
        assertTrue(eq("city", "Lyon").test(LYON));
        assertFalse(ne("city", "Lyon").test(LYON));
        assertTrue(gt("amount", 12).test(LYON));
        assertTrue(ge("id", 7L).test(LYON), "integral numbers compare by value whatever their class");
        assertTrue(lt("id", 7.5).test(LYON), "an integer and a double compare as doubles");
        assertTrue(le("amount", new BigDecimal("12.5")).test(LYON));
        assertTrue(eq("CITY", "Lyon").test(LYON), "a column is found ignoring case when no exact name matches");
    }

    @Test
    void nullsFollowThreeValuedLogic() {
        assertNull(eq("city", "Lyon").evaluate(UNKNOWN));
        assertFalse(not(eq("city", "Lyon")).test(UNKNOWN), "not of unknown is unknown, so the row does not pass");
        assertFalse(and(eq("id", 8), gt("amount", 1)).test(UNKNOWN));
        assertEquals(false, and(eq("id", 9), gt("amount", 1)).evaluate(UNKNOWN), "false and unknown is false");
        assertTrue(or(eq("id", 8), gt("amount", 1)).test(UNKNOWN), "true or unknown is true");
        assertNull(or(eq("id", 9), gt("amount", 1)).evaluate(UNKNOWN));
    }

    @Test
    void aTestForNullIsNeverUnknown() {
        assertEquals(true, isNull("city").evaluate(UNKNOWN));
        assertEquals(false, isNull("city").evaluate(LYON));
        assertEquals(false, isNotNull("CITY").evaluate(UNKNOWN));
        assertTrue(not(isNull("city")).test(LYON));
        assertTrue(or(isNull("amount"), gt("amount", 1)).test(UNKNOWN));
        assertEquals(isNotNull("city"), not(isNull("city")).withoutNot());
        assertEquals(isNull("city"), not(isNotNull("city")).withoutNot());
        assertEquals(Set.of("city"), isNull("city").columns());
        assertEquals("not city is null", not(isNull("city")).toString());
        assertEquals("city is not null", isNotNull("city").toString());
        assertThrows(IllegalArgumentException.class, () -> isNull("nope").test(LYON));
        assertThrows(NullPointerException.class, () -> isNull(null));
    }

    @Test
    void andAndOrFlattenAndAConjunctionSplitsInParts() {
        Filter f = and(eq("id", 1), and(gt("amount", 2), lt("amount", 3)));
        assertEquals(3, f.conjuncts().size());
        assertEquals(List.of(eq("id", 1)), eq("id", 1).conjuncts());
        assertEquals(eq("id", 1), and(eq("id", 1)), "the and of one filter is that filter");
        assertEquals(
                3,
                ((Filter.Or) or(eq("id", 1), or(eq("id", 2), eq("id", 3))))
                        .filters()
                        .size());
        assertEquals(Set.of("id", "amount"), f.columns());
    }

    @Test
    void withoutNotPushesNegationsToTheComparisons() {
        Filter f = not(or(lt("id", 3), and(eq("city", "Lyon"), not(ge("amount", 10)))));
        Filter rewritten = f.withoutNot();
        assertEquals(and(ge("id", 3), or(ne("city", "Lyon"), ge("amount", 10))), rewritten);
        for (Row row : List.of(LYON, UNKNOWN, Row.of(COLUMNS, 1, "Paris", 3.0), Row.of(COLUMNS, 5, "Lyon", 3.0))) {
            assertEquals(f.evaluate(row), rewritten.evaluate(row), "same value for " + row);
        }
    }

    @Test
    void stringsCompareByCodePointLikeTheirUtf8Bytes() {
        String supplementary = new String(Character.toChars(0x1F600)); // above U+FFFF: a surrogate pair
        String high = "�"; // below it, though its UTF-16 unit is larger than a high surrogate
        assertTrue("\uD83D".compareTo(high) < 0, "UTF-16 order puts the surrogate first");
        assertTrue(Filter.compare(supplementary, high) > 0, "code point order does not");
        assertTrue(Filter.compare("ab", "abc") < 0);
    }

    @Test
    void valuesOfDifferentKindsDoNotCompare() {
        assertThrows(IllegalArgumentException.class, () -> gt("city", 3).test(LYON));
        assertThrows(IllegalArgumentException.class, () -> eq("nope", 3).test(LYON));
        assertThrows(NullPointerException.class, () -> eq("city", null));
        assertThrows(IllegalArgumentException.class, () -> eq("city", new Object()));
    }

    @Test
    void aMapOfColumnsIsTestedLikeARow() {
        Map<String, Object> map = new HashMap<>();
        map.put("city", "Lyon");
        map.put("amount", null);
        assertTrue(eq("city", "Lyon").test(map));
        assertFalse(gt("amount", 0).test(map));
        assertThrows(IllegalArgumentException.class, () -> eq("city", "Lyon").test("Lyon"));
    }

    @Test
    void readsAsSqlWould() {
        assertEquals(
                "id >= 3 and (city = 'Lyon' or not amount < 2)",
                and(ge("id", 3), or(eq("city", "Lyon"), not(lt("amount", 2)))).toString());
    }

    @Test
    void aRowKeepsItsColumnsAndNulls() {
        assertEquals(Map.of("id", 7, "city", "Lyon", "amount", 12.5), LYON.toMap());
        assertNull(UNKNOWN.get("city"));
        assertEquals(3, UNKNOWN.size());
        assertFalse(LYON.has("country"));
        assertThrows(IllegalArgumentException.class, () -> Row.of(COLUMNS, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> LYON.get("country"));
    }

    @Test
    void infinitiesAndNaNCompareWithDecimals() {
        BigDecimal huge = new BigDecimal("1e400");
        for (Object above : new Object[] {Double.NaN, Double.POSITIVE_INFINITY, Float.NaN}) {
            assertTrue(Filter.compare(above, huge) > 0);
            assertTrue(Filter.compare(huge, above) < 0);
        }
        assertTrue(Filter.compare(Double.NEGATIVE_INFINITY, huge.negate()) < 0);
        assertEquals(0, Filter.compare(1.5, new BigDecimal("1.50")));
    }
}
