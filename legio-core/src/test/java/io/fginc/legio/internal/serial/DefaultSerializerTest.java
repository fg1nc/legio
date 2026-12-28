package io.fginc.legio.internal.serial;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.TypeSerializer;
import io.fginc.legio.spi.ValueReader;
import io.fginc.legio.spi.ValueWriter;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class DefaultSerializerTest {

    private final DefaultSerializer defaults = DefaultSerializer.withDefaults();

    enum Color {
        RED,
        GREEN {
            @Override
            public String toString() {
                return "green";
            }
        },
        BLUE
    }

    record Address(String street, int zip) {}

    record Customer(String name, Address address, List<Address> previous, Map<String, Color> preferences) {}

    record Line(String sku, int quantity, BigDecimal price) {}

    record Order(UUID id, LocalDate date, Customer customer, List<Line> lines, Optional<String> note) {}

    record WithPrimitives(boolean b, byte by, short s, char c, int i, long l, float f, double d) {}

    record Validated(String code) {
        Validated {
            if (code == null || code.isEmpty()) {
                throw new IllegalArgumentException("code is required");
            }
        }
    }

    /** Not a record, not Serializable: needs a TypeSerializer. */
    static final class Money {
        final long cents;
        final String currency;

        Money(long cents, String currency) {
            this.cents = cents;
            this.currency = currency;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Money m && m.cents == cents && m.currency.equals(currency);
        }

        @Override
        public int hashCode() {
            return Objects.hash(cents, currency);
        }
    }

    static class MoneySerializer implements TypeSerializer<Money> {
        @Override
        public int typeId() {
            return 64;
        }

        @Override
        public Class<Money> type() {
            return Money.class;
        }

        @Override
        public void write(Money value, ValueWriter out) {
            out.writeLong(value.cents);
            out.writeString(value.currency);
        }

        @Override
        public Money read(ValueReader in) {
            return new Money(in.readLong(), in.readString());
        }
    }

    /** Serializable but neither a record nor registered: only Java serialization can write it. */
    static final class Legacy implements Serializable {
        final int value;

        Legacy(int value) {
            this.value = value;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Legacy l && l.value == value;
        }

        @Override
        public int hashCode() {
            return value;
        }
    }

    // --- built-in types -------------------------------------------------------------------------

    @Test
    void everyBuiltInTypeRoundTripsToAnEqualValueOfTheSameClass() {
        List<Object> values = List.of(
                "",
                "héllo wörld ✓ 🦀",
                true,
                false,
                (byte) 0,
                Byte.MIN_VALUE,
                Byte.MAX_VALUE,
                (short) -1,
                Short.MIN_VALUE,
                Short.MAX_VALUE,
                'a',
                '\u0000',
                '￿',
                0,
                -1,
                63,
                -64,
                64,
                Integer.MIN_VALUE,
                Integer.MAX_VALUE,
                0L,
                -1L,
                Long.MIN_VALUE,
                Long.MAX_VALUE,
                0.0f,
                -0.0f,
                Float.NaN,
                Float.MAX_VALUE,
                Float.NEGATIVE_INFINITY,
                0.0,
                -0.0,
                Double.NaN,
                Math.PI,
                Double.MIN_VALUE,
                UUID.randomUUID(),
                new UUID(0, 0),
                BigInteger.ZERO,
                BigInteger.ONE.shiftLeft(200).negate(),
                new BigDecimal("123.4500"),
                new BigDecimal("-1E+12"),
                BigDecimal.ZERO,
                Instant.EPOCH,
                Instant.parse("2026-12-20T10:15:30.123456789Z"),
                Instant.MIN,
                Instant.MAX,
                LocalDate.of(2026, 12, 20),
                LocalDate.MIN,
                LocalDate.MAX,
                LocalTime.MIDNIGHT,
                LocalTime.of(23, 59, 59, 999_999_999),
                LocalDateTime.of(2026, 12, 20, 18, 30, 5, 7),
                OffsetDateTime.of(2026, 12, 20, 18, 30, 0, 0, ZoneOffset.ofHoursMinutes(-3, -30)),
                ZonedDateTime.of(2026, 10, 25, 2, 30, 0, 0, ZoneId.of("Europe/Paris")),
                ZonedDateTime.of(2026, 10, 25, 2, 30, 0, 0, ZoneId.of("Europe/Paris"))
                        .withLaterOffsetAtOverlap(),
                ZonedDateTime.of(2026, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC),
                Duration.ZERO,
                Duration.ofMillis(-1500),
                Duration.ofDays(400).plusNanos(1),
                Period.ZERO,
                Period.of(1, -2, 30),
                Color.RED,
                Color.GREEN,
                DayOfWeek.FRIDAY,
                Optional.empty(),
                Optional.of("x"));
        for (Object value : values) {
            Object back = roundTrip(defaults, value);
            assertEquals(value, back, () -> "round trip of " + value);
            if (!(value instanceof Enum<?>)) {
                assertSame(value.getClass(), back.getClass(), () -> "class of " + value);
            }
        }
        assertSame(Color.GREEN, roundTrip(defaults, Color.GREEN));
        assertEquals(Float.floatToRawIntBits(-0.0f), Float.floatToRawIntBits((Float) roundTrip(defaults, -0.0f)));
    }

    @Test
    void byteArraysAndNullRoundTrip() {
        byte[] bytes = {0, 1, -1, 127, -128};
        assertArrayEquals(bytes, (byte[]) roundTrip(defaults, bytes));
        assertArrayEquals(new byte[0], (byte[]) roundTrip(defaults, new byte[0]));
        assertNull(roundTrip(defaults, null));
        assertEquals(Arrays.asList("a", null, "b"), roundTrip(defaults, Arrays.asList("a", null, "b")));
    }

    @Test
    void collectionsComeBackAsArrayListLinkedHashSetAndLinkedHashMapInIterationOrder() {
        Object list = roundTrip(defaults, List.of(3, 1, 2));
        assertInstanceOf(ArrayList.class, list);
        assertEquals(List.of(3, 1, 2), list);

        Set<String> set = new LinkedHashSet<>(List.of("z", "a", "m"));
        Object setBack = roundTrip(defaults, set);
        assertInstanceOf(LinkedHashSet.class, setBack);
        assertEquals(List.of("z", "a", "m"), new ArrayList<>((Set<?>) setBack));

        Map<String, Object> map =
                new TreeMap<>(Map.of("b", 2L, "a", List.of(Map.of(1, "x")), "c", Optional.of(UUID.randomUUID())));
        Object mapBack = roundTrip(defaults, map);
        assertInstanceOf(LinkedHashMap.class, mapBack);
        assertEquals(map, mapBack);
        assertEquals(List.of("a", "b", "c"), new ArrayList<>(((Map<?, ?>) mapBack).keySet()));
    }

    @Test
    void smallValuesTakeFewBytes() {
        assertEquals(2, defaults.toBytes(42).length);
        assertEquals(2, defaults.toBytes(-42L).length);
        assertEquals(1, defaults.toBytes(true).length);
        assertEquals(1 + 1 + 5, defaults.toBytes("hello").length);
        assertEquals(1 + 16, defaults.toBytes(UUID.randomUUID()).length);
        assertEquals(1 + 3, defaults.toBytes(LocalDate.of(2026, 12, 20)).length);
    }

    // --- records --------------------------------------------------------------------------------

    @Test
    void recordsNestedInRecordsAndCollectionsRoundTripWithoutJavaSerialization() {
        DefaultSerializer noJava = new DefaultSerializer(List.of(), Map.of(), false);
        Order order = sampleOrder();
        assertEquals(order, roundTrip(noJava, order));
        List<Order> orders = List.of(order, sampleOrder());
        assertEquals(orders, roundTrip(noJava, orders));
        Map<Address, List<Customer>> byAddress = Map.of(order.customer().address(), List.of(order.customer()));
        assertEquals(byAddress, roundTrip(noJava, byAddress));
        assertEquals(
                new WithPrimitives(true, (byte) -3, (short) 300, 'é', -7, 1L << 40, 1.5f, -2.25),
                roundTrip(noJava, new WithPrimitives(true, (byte) -3, (short) 300, 'é', -7, 1L << 40, 1.5f, -2.25)));
    }

    @Test
    void equalRecordsGiveEqualBytes() {
        Order order = sampleOrder();
        Order copy =
                new Order(order.id(), order.date(), order.customer(), new ArrayList<>(order.lines()), order.note());
        assertArrayEquals(defaults.toBytes(order), defaults.toBytes(copy));
    }

    @Test
    void aRegisteredRecordIsWrittenWithItsIdInsteadOfItsClassName() {
        DefaultSerializer registered = new DefaultSerializer(List.of(), Map.of(Address.class, 100), false);
        Address address = new Address("1 rue de la Paix", 75002);
        byte[] bytes = registered.toBytes(address);
        assertEquals(address, registered.fromBytes(bytes));
        assertEquals(100, bytes[0]);
        assertEquals(
                defaults.toBytes(address).length - 1 - Address.class.getName().length(), bytes.length);
        assertTrue(!new String(bytes, StandardCharsets.ISO_8859_1).contains("Address"));
    }

    @Test
    void theCanonicalConstructorRunsOnRead() {
        record Unchecked(String code) {}
        DefaultSerializer writer = new DefaultSerializer(List.of(), Map.of(Unchecked.class, 90), true);
        DefaultSerializer reader = new DefaultSerializer(List.of(), Map.of(Validated.class, 90), true);
        assertEquals(new Validated("x"), reader.fromBytes(writer.toBytes(new Unchecked("x"))));
        LegioException e =
                assertThrows(LegioException.class, () -> reader.fromBytes(writer.toBytes(new Unchecked(""))));
        assertTrue(e.getMessage().contains("rejected") && e.getMessage().contains("code is required"), e.getMessage());
    }

    // --- schema evolution -----------------------------------------------------------------------

    record PersonV1(String name, int age, String email) {}

    /** {@code email} removed, {@code tags} and {@code score} added, components reordered. */
    record PersonV2(List<String> tags, String name, long score, int age) {}

    record Badge(String label) {}

    record PersonWithBadge(String name, Badge badge, int age) {}

    @Test
    void aReaderGetsDefaultsForAddedComponentsAndIgnoresRemovedOnes() {
        DefaultSerializer v1 = new DefaultSerializer(List.of(), Map.of(PersonV1.class, 200), false);
        DefaultSerializer v2 = new DefaultSerializer(List.of(), Map.of(PersonV2.class, 200), false);

        byte[] old = v1.toBytes(new PersonV1("Ada", 36, "ada@example.org"));
        assertEquals(new PersonV2(null, "Ada", 0L, 36), v2.fromBytes(old));

        byte[] newer = v2.toBytes(new PersonV2(List.of("math"), "Grace", 99L, 45));
        assertEquals(new PersonV1("Grace", 45, null), v1.fromBytes(newer));

        // Inside collections too.
        assertEquals(
                List.of(new PersonV2(null, "Ada", 0L, 36)),
                v2.fromBytes(v1.toBytes(List.of(new PersonV1("Ada", 36, "x")))));
    }

    @Test
    void aRemovedComponentIsSkippedEvenWhenTheReaderDoesNotKnowItsType() {
        DefaultSerializer writer =
                new DefaultSerializer(List.of(), Map.of(PersonWithBadge.class, 200, Badge.class, 201), false);
        DefaultSerializer reader = new DefaultSerializer(List.of(), Map.of(PersonV1.class, 200), false);
        byte[] bytes = writer.toBytes(new PersonWithBadge("Linus", new Badge("kernel"), 55));
        assertEquals(new PersonV1("Linus", 55, null), reader.fromBytes(bytes));
        // The badge itself cannot be read where id 201 is unknown.
        LegioException e = assertThrows(LegioException.class, () -> reader.fromBytes(writer.toBytes(new Badge("x"))));
        assertTrue(e.getMessage().contains("Unknown type id 201"), e.getMessage());
    }

    @Test
    void aComponentThatChangedTypeFailsWithItsName() {
        record AgeAsText(String name, String age) {}
        DefaultSerializer v1 = new DefaultSerializer(List.of(), Map.of(PersonV1.class, 200), false);
        DefaultSerializer changed = new DefaultSerializer(List.of(), Map.of(AgeAsText.class, 200), false);
        LegioException e =
                assertThrows(LegioException.class, () -> changed.fromBytes(v1.toBytes(new PersonV1("Ada", 36, null))));
        assertTrue(
                e.getMessage().contains("AgeAsText.age") && e.getMessage().contains("java.lang.Integer"),
                e.getMessage());
    }

    @Test
    void anEnumConstantIsReadByNameAndAMissingOneIsNamed() {
        enum Before {
            LOW,
            HIGH
        }
        enum After {
            HIGH,
            MEDIUM
        }
        DefaultSerializer writer = new DefaultSerializer(List.of(), Map.of(Before.class, 70), false);
        DefaultSerializer reader = new DefaultSerializer(List.of(), Map.of(After.class, 70), false);
        assertSame(After.HIGH, reader.fromBytes(writer.toBytes(Before.HIGH)));
        LegioException e = assertThrows(LegioException.class, () -> reader.fromBytes(writer.toBytes(Before.LOW)));
        assertTrue(e.getMessage().contains("no constant LOW"), e.getMessage());
    }

    // --- type serializers and registry errors ---------------------------------------------------

    @Test
    void aTypeSerializerWritesItsTypeAlsoInsideRecordsAndCollections() {
        record Invoice(String id, Money total, List<Money> parts) {}
        DefaultSerializer serializer = new DefaultSerializer(List.of(new MoneySerializer()), Map.of(), false);
        Money money = new Money(1999, "EUR");
        assertEquals(1 + 2 + 4, serializer.toBytes(money).length);
        Invoice invoice = new Invoice("F-1", money, List.of(new Money(1, "EUR"), new Money(-5, "USD")));
        assertEquals(invoice, roundTrip(serializer, invoice));
    }

    @Test
    void registrationErrorsAreClear() {
        assertMessage(
                IllegalArgumentException.class,
                "reserved",
                () -> new DefaultSerializer(List.of(), Map.of(Address.class, 63), true));
        assertMessage(
                IllegalArgumentException.class,
                "given to both",
                () -> new DefaultSerializer(List.of(new MoneySerializer()), Map.of(Address.class, 64), true));
        assertMessage(
                IllegalArgumentException.class,
                "registered twice",
                () -> new DefaultSerializer(
                        List.of(new MoneySerializer(), new MoneySerializer() {
                            @Override
                            public int typeId() {
                                return 65;
                            }
                        }),
                        Map.of(),
                        true));
        assertMessage(
                IllegalArgumentException.class,
                "neither a record nor an enum",
                () -> new DefaultSerializer(List.of(), Map.of(Legacy.class, 80), true));
        assertMessage(
                IllegalArgumentException.class,
                "exact class",
                () -> new DefaultSerializer(
                        List.of(new TypeSerializer<Number>() {
                            @Override
                            public int typeId() {
                                return 66;
                            }

                            @Override
                            public Class<Number> type() {
                                return Number.class;
                            }

                            @Override
                            public void write(Number value, ValueWriter out) {}

                            @Override
                            public Number read(ValueReader in) {
                                return null;
                            }
                        }),
                        Map.of(),
                        true));
    }

    @Test
    void readErrorsNameWhatIsMissing() {
        assertMessage(
                LegioException.class,
                "Unknown type id 300",
                () -> defaults.fromBytes(new DefaultSerializer(List.of(), Map.of(Address.class, 300), true)
                        .toBytes(new Address("x", 1))));
        assertMessage(
                LegioException.class,
                "class com.example.Gone is not found",
                () -> defaults.fromBytes(recordBytesNamed("com.example.Gone")));
        assertMessage(
                LegioException.class,
                "java.lang.String is not a record",
                () -> defaults.fromBytes(recordBytesNamed("java.lang.String")));
        byte[] valid = defaults.toBytes(sampleOrder());
        assertMessage(
                LegioException.class,
                "Corrupt value",
                () -> defaults.fromBytes(Arrays.copyOf(valid, valid.length - 3)));
        assertMessage(
                LegioException.class,
                "bytes left after the value",
                () -> defaults.fromBytes(Arrays.copyOf(valid, valid.length + 1)));
        assertMessage(LegioException.class, "Unknown built-in type id 50", () -> defaults.fromBytes(new byte[] {50}));
    }

    @Test
    void readValueWithATypeChecksIt() {
        record Wrapper(Object value) {}
        TypeSerializer<Money> strict = new MoneySerializer() {
            @Override
            public int typeId() {
                return 99;
            }

            @Override
            public void write(Money value, ValueWriter out) {
                out.writeValue("not a long");
            }

            @Override
            public Money read(ValueReader in) {
                return new Money(in.readValue(Long.class), "EUR");
            }
        };
        DefaultSerializer serializer = new DefaultSerializer(List.of(strict), Map.of(), false);
        assertMessage(
                LegioException.class,
                "Expected a java.lang.Long but read a java.lang.String",
                () -> serializer.fromBytes(serializer.toBytes(new Wrapper(new Money(1, "EUR")))));
    }

    // --- Java serialization fallback ------------------------------------------------------------

    @Test
    void javaSerializationIsTheFallbackForSerializableObjectsAndCanBeTurnedOff() {
        Legacy legacy = new Legacy(7);
        byte[] bytes = defaults.toBytes(legacy);
        assertEquals(legacy, defaults.fromBytes(bytes));
        assertEquals(List.of(legacy), roundTrip(defaults, List.of(legacy)));

        DefaultSerializer noJava = new DefaultSerializer(List.of(), Map.of(), false);
        assertMessage(
                LegioException.class,
                Legacy.class.getName() + ": no TypeSerializer is registered for it and Java serialization is off",
                () -> noJava.toBytes(legacy));
        assertMessage(LegioException.class, "Java serialization is off", () -> noJava.toBytes(List.of(legacy)));
        assertMessage(
                LegioException.class, "written with Java serialization, which is off", () -> noJava.fromBytes(bytes));
    }

    @Test
    void aTypeWithNoFormAtAllIsNamed() {
        assertMessage(
                LegioException.class,
                "Cannot serialize " + Money.class.getName() + ": register a TypeSerializer",
                () -> defaults.toBytes(new Money(1, "EUR")));
    }

    // --- helpers --------------------------------------------------------------------------------

    private static Order sampleOrder() {
        Address home = new Address("12 avenue Foch", 75016);
        Customer customer = new Customer(
                "Ada",
                home,
                List.of(new Address("1 rue Neuve", 69001)),
                Map.of("car", Color.BLUE, "door", Color.GREEN));
        return new Order(
                UUID.randomUUID(),
                LocalDate.of(2026, 12, 20),
                customer,
                List.of(new Line("bolt", 100, new BigDecimal("0.15")), new Line("nut", 100, new BigDecimal("0.05"))),
                Optional.of("deliver before noon"));
    }

    private static Object roundTrip(DefaultSerializer serializer, Object value) {
        return serializer.fromBytes(serializer.toBytes(value));
    }

    /** A record value naming {@code className}, with no component. */
    private static byte[] recordBytesNamed(String className) {
        byte[] name = className.getBytes(StandardCharsets.UTF_8);
        byte[] bytes = new byte[name.length + 3];
        bytes[0] = 41;
        bytes[1] = (byte) name.length;
        System.arraycopy(name, 0, bytes, 2, name.length);
        bytes[bytes.length - 1] = 0;
        return bytes;
    }

    private static void assertMessage(
            Class<? extends Throwable> type, String part, org.junit.jupiter.api.function.Executable call) {
        Throwable e = assertThrows(type, call);
        assertTrue(e.getMessage().contains(part), () -> "expected \"" + part + "\" in: " + e.getMessage());
    }

    @Test
    void valuesNestedTooDeepAreRefusedWithAnError() {
        byte[] nested = new byte[200_001];
        java.util.Arrays.fill(nested, (byte) DefaultSerializer.OPTIONAL);
        nested[200_000] = DefaultSerializer.NULL;
        LegioException refused = assertThrows(LegioException.class, () -> defaults.fromBytes(nested));
        assertTrue(refused.getMessage().contains("nested more than"), refused.getMessage());

        Object deep = "x";
        for (int i = 0; i < DefaultSerializer.MAX_DEPTH; i++) {
            deep = java.util.List.of(deep);
        }
        assertEquals(deep, defaults.fromBytes(defaults.toBytes(deep)));
        Object tooDeep = java.util.List.of(deep);
        assertThrows(LegioException.class, () -> defaults.toBytes(tooDeep));
    }
}
