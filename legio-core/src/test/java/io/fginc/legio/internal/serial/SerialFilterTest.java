package io.fginc.legio.internal.serial;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Java deserialization reads only the classes of its allow list. */
class SerialFilterTest {

    /** Serializable, in java.sql: outside the default list. */
    private static final Timestamp OUTSIDE = new Timestamp(1_000);

    @Test
    void aClassOutsideTheListIsRefusedWithItsName() {
        byte[] bytes = JavaSerialization.serialize(OUTSIDE);
        LegioException refused =
                assertThrows(LegioException.class, () -> JavaSerialization.deserialize(bytes, SerialFilter.DEFAULT));
        assertTrue(refused.getMessage().contains("java.sql.Timestamp"), refused.getMessage());
        assertTrue(refused.getMessage().contains("LEGIO_JAVA_SERIALIZATION_ALLOW"), refused.getMessage());
    }

    @Test
    void aClassInsideAListOfTheJdkBaseOrAllowedByPatternIsRead() {
        ArrayList<Object> list = new ArrayList<>(List.of("a", 1, Map.of("k", 3L), List.of(2.5)));
        assertEquals(list, JavaSerialization.deserialize(JavaSerialization.serialize(list), SerialFilter.DEFAULT));
        assertArrayEquals(new int[][] {{2}}, (int[][])
                JavaSerialization.deserialize(JavaSerialization.serialize(new int[][] {{2}}), SerialFilter.DEFAULT));
        byte[] bytes = JavaSerialization.serialize(OUTSIDE);
        for (String pattern : List.of("java.sql.Timestamp", "java.sql.*", "java.**", "java.sql.Time*")) {
            assertEquals(
                    OUTSIDE,
                    JavaSerialization.deserialize(bytes, new SerialFilter(List.of(pattern), Set.of())),
                    pattern);
        }
        assertThrows(
                LegioException.class,
                () -> JavaSerialization.deserialize(bytes, new SerialFilter(List.of("java.*"), Set.of())),
                "java.* covers the classes of java, not of java.sql");
    }

    @Test
    void theDefaultListIsTheExportedJdkBaseLegioAndRegisteredTypes() throws Exception {
        SerialFilter filter = new SerialFilter(List.of(), Set.of(Timestamp.class));
        assertTrue(SerialFilter.DEFAULT.accepts(String[][].class));
        assertTrue(SerialFilter.DEFAULT.accepts(long[].class));
        assertTrue(SerialFilter.DEFAULT.accepts(io.fginc.legio.Member.class));
        assertFalse(SerialFilter.DEFAULT.accepts(Class.forName("jdk.internal.misc.VM")), "not exported");
        assertFalse(SerialFilter.DEFAULT.accepts(Timestamp[].class));
        assertTrue(filter.accepts(Timestamp[].class), "a registered type");
        assertFalse(SerialFilter.DEFAULT.accepts(org.junit.jupiter.api.Test.class), "a library");
    }

    @Test
    void anArrayLongerThanItsStreamIsRefusedBeforeItIsAllocated() {
        byte[] bytes = JavaSerialization.serialize(new long[1]);
        int at = bytes.length - 8 - 4; // the length, before the only element
        bytes[at] = 0x7F;
        bytes[at + 1] = (byte) 0xFF;
        bytes[at + 2] = (byte) 0xFF;
        bytes[at + 3] = (byte) 0xF7;
        LegioException refused =
                assertThrows(LegioException.class, () -> JavaSerialization.deserialize(bytes, SerialFilter.DEFAULT));
        assertTrue(refused.getMessage().contains("array of 2147483639 elements"), refused.getMessage());
    }

    @Test
    void objectsNestedTooDeepAreRefused() {
        Object[] root = new Object[1];
        Object[] last = root;
        for (int i = 0; i < SerialFilter.MAX_JAVA_DEPTH + 10; i++) {
            Object[] next = new Object[1];
            last[0] = next;
            last = next;
        }
        byte[] bytes = JavaSerialization.serialize(root);
        LegioException refused =
                assertThrows(LegioException.class, () -> JavaSerialization.deserialize(bytes, SerialFilter.DEFAULT));
        assertTrue(refused.getMessage().contains("nested more than"), refused.getMessage());

        Object[] shallow = new Object[] {new Object[] {new Object[] {"a"}}};
        assertEquals(
                "a",
                ((Object[]) ((Object[]) ((Object[]) JavaSerialization.deserialize(
                                                JavaSerialization.serialize(shallow), SerialFilter.DEFAULT))
                                        [0])
                                [0])
                        [0]);
    }
}
