package io.fginc.legio.query;

import static io.fginc.legio.query.Predicates.and;
import static io.fginc.legio.query.Predicates.between;
import static io.fginc.legio.query.Predicates.equal;
import static io.fginc.legio.query.Predicates.greaterThan;
import static io.fginc.legio.query.Predicates.in;
import static io.fginc.legio.query.Predicates.lessOrEqual;
import static io.fginc.legio.query.Predicates.lessThan;
import static io.fginc.legio.query.Predicates.not;
import static io.fginc.legio.query.Predicates.notEqual;
import static io.fginc.legio.query.Predicates.or;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.MapConfig.IndexType;
import io.fginc.legio.api.LegioException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Attribute paths, comparisons, conditions and the index plan of a query. */
class PredicatesTest {

    public record Order(String id, Customer customer, double amount, boolean paid) {}

    public record Customer(String name, Integer zip) {}

    public static final class Bean {
        public final String label = "field";

        public int getCount() {
            return 4;
        }

        public boolean isActive() {
            return true;
        }
    }

    private static final Order ORDER = new Order("o1", new Customer("Ann", 75001), 12.5, true);

    private static boolean test(EntryPredicate<?, ?> p, Object key, Object value) throws Exception {
        return Predicates.test(p, key, value);
    }

    @Test
    void pathsReadComponentsGettersFieldsMapsAndTheKey() {
        assertEquals("Ann", new AttributePath("customer.name").read("k", ORDER));
        assertEquals(12.5, new AttributePath("amount").read("k", ORDER));
        assertEquals(4, new AttributePath("count").read("k", new Bean()));
        assertEquals(true, new AttributePath("active").read("k", new Bean()));
        assertEquals("field", new AttributePath("label").read("k", new Bean()));
        assertEquals(3, new AttributePath("a.b").read("k", Map.of("a", Map.of("b", 3))));
        assertEquals("k", new AttributePath("__key").read("k", ORDER));
        assertEquals("Ann", new AttributePath("__key.customer.name").read(ORDER, "v"));
        assertEquals(ORDER, new AttributePath("this").read("k", ORDER));
        assertNull(new AttributePath("customer.zip").read("k", new Order("o", null, 0, false)), "null on the way");
        LegioException missing = assertThrows(LegioException.class, () -> new AttributePath("price").read("k", ORDER));
        assertTrue(missing.getMessage().contains("price"), missing.getMessage());
        assertThrows(IllegalArgumentException.class, () -> new AttributePath("a..b"));
    }

    @Test
    void aPathKeepsWorkingAfterSerialization() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(new AttributePath("customer.name"));
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            assertEquals("Ann", ((AttributePath) in.readObject()).read("k", ORDER));
        }
    }

    @Test
    void numbersCompareByValueWhateverTheirType() {
        assertEquals(Long.MIN_VALUE, Attributes.canonical(-0x1p63));
        assertEquals(0x1p63, Attributes.canonical(0x1p63));
        assertEquals(30L, Attributes.canonical(30));
        assertEquals(30L, Attributes.canonical(30.0));
        assertEquals(30L, Attributes.canonical(new BigDecimal("30.00")));
        assertEquals(30L, Attributes.canonical(BigInteger.valueOf(30)));
        assertEquals(0.5, Attributes.canonical(new BigDecimal("0.50")));
        assertEquals(0.5, Attributes.canonical(0.5f));
        assertEquals(new BigDecimal("0.1"), Attributes.canonical(new BigDecimal("0.10")));
        assertEquals(
                Integer.valueOf(0),
                Attributes.compare(Attributes.canonical(2.5), Attributes.canonical(new BigDecimal("2.5"))));
        assertEquals(-1, Integer.signum(Attributes.compare(1L, 1.5)));
        assertEquals(1, Integer.signum(Attributes.compare(Double.POSITIVE_INFINITY, Long.MAX_VALUE)));
        assertNull(Attributes.compare("1", 1L), "different kinds");
        assertNull(Attributes.compare(List.of(), List.of()), "no natural order");
        assertTrue(Attributes.ORDER.compare("1", 1L) != 0, "the index order separates kinds");
    }

    @Test
    void conditionsMatchAsDocumented() throws Exception {
        assertTrue(test(equal("customer.zip", 75001L), "k", ORDER));
        assertTrue(test(equal("amount", new BigDecimal("12.50")), "k", ORDER));
        assertFalse(test(equal("customer.zip", "75001"), "k", ORDER), "a string never equals a number");
        assertTrue(test(in("customer.name", "Bob", "Ann"), "k", ORDER));
        assertTrue(test(between("amount", 12, 13), "k", ORDER));
        assertFalse(test(greaterThan("amount", 12.5), "k", ORDER));
        assertTrue(test(lessOrEqual("amount", 12.5), "k", ORDER));
        assertTrue(test(greaterThan("customer.name", "Al"), "k", ORDER));
        assertFalse(test(greaterThan("customer.name", 3), "k", ORDER), "another kind never matches a range");
        assertTrue(test(equal("paid", true), "k", ORDER));
        Order anonymous = new Order("o2", new Customer("Bob", null), 1, false);
        assertFalse(test(equal("customer.zip", 1), "k", anonymous), "null matches nothing");
        assertTrue(test(not(equal("customer.zip", 1)), "k", anonymous));
        assertFalse(test(notEqual("customer.zip", 1), "k", anonymous), "notEqual needs a value");
        assertTrue(test(notEqual("customer.zip", 1), "k", ORDER));
        assertTrue(test(and(equal("paid", true), (k, v) -> k.equals("k")), "k", ORDER));
        assertTrue(test(or(equal("paid", false), equal("__key", "k")), "k", ORDER));
        assertThrows(NullPointerException.class, () -> equal("a", null));
        assertThrows(IllegalArgumentException.class, () -> equal("a", new Object()));
        assertThrows(IllegalArgumentException.class, Predicates::and);
    }

    @Test
    void aDoubleMeetsADecimalConstantAtItsNearestDouble() throws Exception {
        Order tenCents = new Order("o", null, 0.1, false);
        assertTrue(test(equal("amount", new BigDecimal("0.1")), "k", tenCents));
        assertTrue(test(lessOrEqual("amount", new BigDecimal("0.10")), "k", tenCents));
        assertFalse(test(lessThan("amount", new BigDecimal("0.1")), "k", tenCents));
        assertTrue(test(equal("this", new BigDecimal("0.30")), "k", 0.3));
        assertFalse(test(equal("this", new BigDecimal("0.3")), "k", 0.1 + 0.2), "0.1 + 0.2 != 0.3 in Java too");
        assertFalse(test(lessThan("this", new BigDecimal("0.3")), "k", 0.3));
        assertFalse(test(equal("this", new BigDecimal("0.1")), "k", 0.1f), "a float widens to a double");
        assertTrue(test(equal("this", new BigDecimal("1.10")), "k", new BigDecimal("1.1")), "a BigDecimal is exact");
        assertFalse(test(equal("this", new BigDecimal("0.1")), "k", new BigDecimal("0.10000000000000000001")));
        assertTrue(test(equal("this", new BigDecimal("9007199254740993.0")), "k", 9007199254740993L));
        assertFalse(test(equal("this", new BigDecimal("9007199254740993.0")), "k", 9007199254740992L));
        assertFalse(test(equal("this", 9007199254740992.0), "k", 9007199254740993L), "a long stays exact");
        assertFalse(test(equal("this", 0.1), "k", new BigDecimal("0.1")), "a double constant is its binary value");
    }

    @Test
    void anIndexLooksADecimalConstantUpAsItselfAndItsNearestDouble() {
        Map<String, IndexType> indexes = Map.of("amount", IndexType.SORTED);
        BigDecimal tenCents = new BigDecimal("0.1");
        assertEquals(
                new IndexLookup.Equal("amount", List.of(tenCents, 0.1)),
                JavaQueries.plan(equal("amount", tenCents), indexes));
        assertEquals(
                new IndexLookup.Equal("amount", List.of(0.5)),
                JavaQueries.plan(equal("amount", new BigDecimal("0.50")), indexes),
                "a double holds it");
        assertEquals(
                new IndexLookup.Range("amount", tenCents, true, null, false),
                JavaQueries.plan(greaterThan("amount", tenCents), indexes),
                "0.1 is below the double 0.1");
        assertEquals(
                new IndexLookup.Range("amount", null, false, 0.1, true),
                JavaQueries.plan(lessThan("amount", tenCents), indexes));
        assertEquals(
                new IndexLookup.Range("amount", 0.3, true, 0.30000000000000004, true),
                JavaQueries.plan(
                        between("amount", new BigDecimal("0.3"), new BigDecimal("0.30000000000000004")), indexes),
                "each bound widened to cover its double");
    }

    @Test
    void thePlanUsesTheIndexesThatCoverTheMatches() {
        Map<String, IndexType> indexes = Map.of("city", IndexType.HASH, "age", IndexType.SORTED);
        assertInstanceOf(IndexLookup.Equal.class, JavaQueries.plan(equal("city", "Paris"), indexes));
        assertInstanceOf(IndexLookup.Equal.class, JavaQueries.plan(equal("age", 3), indexes));
        assertInstanceOf(IndexLookup.Range.class, JavaQueries.plan(between("age", 1, 2), indexes));
        assertNull(JavaQueries.plan(greaterThan("city", "M"), indexes), "a range on a hash index");
        assertNull(JavaQueries.plan(equal("name", "x"), indexes), "no index");
        assertNull(JavaQueries.plan((k, v) -> true, indexes), "a lambda");
        assertNull(JavaQueries.plan(not(equal("city", "x")), indexes));
        assertInstanceOf(
                IndexLookup.Equal.class,
                JavaQueries.plan(and(equal("city", "x"), (k, v) -> true), indexes),
                "an and uses what it can");
        assertInstanceOf(
                IndexLookup.All.class, JavaQueries.plan(and(equal("city", "x"), between("age", 1, 2)), indexes));
        assertInstanceOf(
                IndexLookup.Any.class, JavaQueries.plan(or(equal("city", "x"), between("age", 1, 2)), indexes));
        assertNull(JavaQueries.plan(or(equal("city", "x"), (k, v) -> true), indexes), "an or needs every branch");
        assertEquals(
                new IndexLookup.Equal("age", List.of(30L)),
                JavaQueries.plan(equal("age", 30.0), indexes),
                "constants are canonical");
    }

    @Test
    void aConditionWrittenAsTextBindsAndBeforeOr() throws Exception {
        record City(String name, int people) {}
        EntryPredicate<String, City> where = Predicates.where(" name = 'Paris' or people >= 10 AND people < 20.5 ");
        assertTrue(where.test("k", new City("Paris", 1)));
        assertTrue(where.test("k", new City("Lyon", 20)));
        assertFalse(where.test("k", new City("Lyon", 21)));
        assertTrue(Predicates.<String, String>where("__key != 'a' and this = 'x y'")
                .test("b", "x y"));
        assertTrue(Predicates.<String, String>where("*").test("b", "anything"));
        String longest = String.join(" or ", Collections.nCopies(32, "this = 1"));
        assertTrue(Predicates.<String, Integer>where(longest).test("k", 1));
        for (String invalid :
                List.of("", "this", "this = 'a' and", "toString() = 'a'", "* and this = 1", longest + " or this = 1"))
            assertThrows(IllegalArgumentException.class, () -> Predicates.where(invalid), invalid);
        assertThrows(IllegalArgumentException.class, () -> Predicates.where(null));
        assertThrows(IllegalArgumentException.class, () -> Predicates.where("this = '" + "x".repeat(4096) + "'"));
    }
}
