package io.fginc.legio.internal.serial;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.TypeSerializer;
import io.fginc.legio.spi.ValueReader;
import io.fginc.legio.spi.ValueWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ValueTextTest {

    private final DefaultSerializer serializer = DefaultSerializer.withDefaults();

    enum Status {
        PAID
    }

    record Line(String sku, int quantity) {}

    record Order(long id, String city, List<Line> lines, Status status, Optional<String> note) {}

    @Test
    void builtInTypesReadLikeTheirLiterals() {
        assertEquals("\"Lyon \\\"centre\\\"\\n\"", describe("Lyon \"centre\"\n"));
        assertEquals("42", describe(42));
        assertEquals("-7", describe(-7L));
        assertEquals("true", describe(true));
        assertEquals("'c'", describe('c'));
        assertEquals("12.50", describe(new BigDecimal("12.50")));
        assertEquals("1E+10000", describe(new BigDecimal("1E+10000")));
        assertEquals("1E+3", String.valueOf(new BigDecimal("1E+3")));
        assertEquals("1000", describe(new BigDecimal("1E+3")), "plain, never in scientific notation");
        assertEquals("2026-12-20", describe(LocalDate.of(2026, 12, 20)));
        UUID id = UUID.fromString("3f2a9c1e-0000-4000-8000-000000000001");
        assertEquals(id.toString(), describe(id));
        assertEquals("[1, \"a\", null]", describe(new ArrayList<>(java.util.Arrays.asList(1, "a", null))));
        assertEquals("[2, 1]", describe(new LinkedHashSet<>(List.of(2, 1))));
        Map<String, Integer> map = new LinkedHashMap<>();
        map.put("a", 1);
        map.put("b", 2);
        assertEquals("{\"a\"=1, \"b\"=2}", describe(map));
        assertEquals("Optional.empty", describe(Optional.empty()));
        assertEquals("Optional[\"x\"]", describe(Optional.of("x")));
        assertEquals("bytes[3] 0a1bff", describe(new byte[] {0x0a, 0x1b, (byte) 0xff}));
        assertTrue(describe(new byte[40]).endsWith("00…"), describe(new byte[40]));
    }

    @Test
    void recordsAndEnumsAreRenderedWithoutTheirClass() {
        Order order = new Order(42, "Lyon", List.of(new Line("A-1", 2)), Status.PAID, Optional.empty());
        assertEquals(
                "ValueTextTest.Order[id=42, city=\"Lyon\", lines=[ValueTextTest.Line[sku=\"A-1\", quantity=2]],"
                        + " status=ValueTextTest.Status.PAID, note=Optional.empty]",
                describe(order));

        // The same bytes as written by an application whose classes this JVM lacks: same-length names.
        byte[] bytes = replace(serializer.toBytes(order), "ValueTextTest", "AbsentClass12");
        LegioException e = assertThrows(LegioException.class, () -> serializer.fromBytes(bytes));
        assertTrue(e.getMessage().contains("is not found"), e.getMessage());
        assertEquals(
                "AbsentClass12.Order[id=42, city=\"Lyon\", lines=[AbsentClass12.Line[sku=\"A-1\", quantity=2]],"
                        + " status=AbsentClass12.Status.PAID, note=Optional.empty]",
                serializer.describe(bytes));
    }

    @Test
    void registeredTypesAreRenderedByTheirRegistration() {
        TypeSerializer<StringBuilder> text = new TypeSerializer<>() {
            @Override
            public int typeId() {
                return 70;
            }

            @Override
            public Class<StringBuilder> type() {
                return StringBuilder.class;
            }

            @Override
            public void write(StringBuilder value, ValueWriter out) {
                out.writeString(value.toString());
            }

            @Override
            public StringBuilder read(ValueReader in) {
                return new StringBuilder(in.readString());
            }
        };
        DefaultSerializer registered =
                new DefaultSerializer(List.of(text), Map.<Class<?>, Integer>of(Line.class, 71, Status.class, 72), true);
        assertEquals("built", registered.describe(registered.toBytes(new StringBuilder("built"))));
        assertEquals(
                "ValueTextTest.Line[sku=\"B\", quantity=1]", registered.describe(registered.toBytes(new Line("B", 1))));
        assertEquals("ValueTextTest.Status.PAID", registered.describe(registered.toBytes(Status.PAID)));

        LegioException unknown =
                assertThrows(LegioException.class, () -> serializer.describe(registered.toBytes(new Line("B", 1))));
        assertTrue(unknown.getMessage().startsWith("Unknown type id 71"), unknown.getMessage());
    }

    @Test
    void javaSerializedValuesShowTheirClassAndAreNeverDeserialized() {
        byte[] bytes = serializer.toBytes(new Date(0));
        String text = serializer.describe(bytes);
        assertTrue(text.startsWith("<Java serialization: java.util.Date, "), text);
        DefaultSerializer off = new DefaultSerializer(List.of(), Map.of(), false);
        assertTrue(off.describe(bytes).startsWith("<Java serialization: java.util.Date"), "shown even when off");
    }

    @Test
    void sealedCorruptAndTooDeepBytesFailWithAMessage() {
        byte[] sealed = {(byte) DefaultSerializer.SEALED, 2, 'k', '1', 0, 0};
        LegioException e = assertThrows(LegioException.class, () -> serializer.describe(sealed));
        assertTrue(e.getMessage().startsWith("The stored value is encrypted"), e.getMessage());

        byte[] trailing = new byte[] {serializer.toBytes(1)[0], serializer.toBytes(1)[1], 9};
        assertThrows(LegioException.class, () -> serializer.describe(trailing));
        assertThrows(LegioException.class, () -> serializer.describe(new byte[] {DefaultSerializer.STRING, 50}));

        byte[] deep = new byte[DefaultSerializer.MAX_DEPTH + 10];
        java.util.Arrays.fill(deep, (byte) DefaultSerializer.OPTIONAL);
        deep[deep.length - 1] = DefaultSerializer.STRING; // never reached
        LegioException tooDeep = assertThrows(LegioException.class, () -> serializer.describe(deep));
        assertTrue(tooDeep.getMessage().contains("nested more than"), tooDeep.getMessage());
    }

    private String describe(Object value) {
        return serializer.describe(serializer.toBytes(value));
    }

    private static byte[] replace(byte[] bytes, String from, String to) {
        byte[] f = from.getBytes(StandardCharsets.UTF_8);
        byte[] t = to.getBytes(StandardCharsets.UTF_8);
        byte[] out = bytes.clone();
        int count = 0;
        for (int i = 0; i + f.length <= out.length; i++) {
            if (java.util.Arrays.equals(out, i, i + f.length, f, 0, f.length)) {
                System.arraycopy(t, 0, out, i, t.length);
                count++;
            }
        }
        assertTrue(count > 0, "nothing replaced");
        return out;
    }
}
