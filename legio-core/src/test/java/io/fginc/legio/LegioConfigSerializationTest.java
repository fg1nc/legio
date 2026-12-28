package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.TypeSerializer;
import io.fginc.legio.spi.ValueReader;
import io.fginc.legio.spi.ValueWriter;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class LegioConfigSerializationTest {

    record Point(int x, int y) {}

    enum Level {
        LOW,
        HIGH
    }

    static final class Opaque {}

    static final class OpaqueSerializer implements TypeSerializer<Opaque> {
        private final int id;

        OpaqueSerializer(int id) {
            this.id = id;
        }

        @Override
        public int typeId() {
            return id;
        }

        @Override
        public Class<Opaque> type() {
            return Opaque.class;
        }

        @Override
        public void write(Opaque value, ValueWriter out) {}

        @Override
        public Opaque read(ValueReader in) {
            return new Opaque();
        }
    }

    @Test
    void registrationsAreKeptInOrderAndJavaSerializationIsOnByDefault() {
        OpaqueSerializer opaque = new OpaqueSerializer(64);
        LegioConfig config = LegioConfig.builder()
                .registerType(Point.class, 100)
                .registerType(Level.class, 65)
                .typeSerializer(opaque)
                .build();
        assertEquals(Map.of(Point.class, 100, Level.class, 65), config.registeredTypes());
        assertEquals(
                List.of(Point.class, Level.class),
                List.copyOf(config.registeredTypes().keySet()));
        assertEquals(List.of(opaque), config.typeSerializers());
        assertTrue(config.javaSerialization());
        assertFalse(LegioConfig.builder().javaSerialization(false).build().javaSerialization());
        assertFalse(LegioConfig.builder()
                .environment(Map.of("LEGIO_JAVA_SERIALIZATION", "false"))
                .build()
                .javaSerialization());
    }

    @Test
    void badRegistrationsFailAtOnce() {
        LegioConfig.Builder builder = LegioConfig.builder().registerType(Point.class, 100);
        assertMessage("given to both", () -> builder.registerType(Level.class, 100));
        assertMessage("registered twice", () -> builder.registerType(Point.class, 101));
        assertMessage("given to both", () -> builder.typeSerializer(new OpaqueSerializer(100)));
        assertMessage("reserved", () -> builder.registerType(Level.class, 63));
        assertMessage("neither a record nor an enum", () -> builder.registerType(Opaque.class, 102));
        // The failed calls changed nothing.
        assertEquals(Map.of(Point.class, 100), builder.build().registeredTypes());
        builder.registerType(Level.class, 101);
    }

    @Test
    void aCustomSerializerExcludesTheBuiltInOptions() {
        Serializer custom = new Serializer() {
            @Override
            public byte[] toBytes(Object value) {
                return new byte[0];
            }

            @Override
            public Object fromBytes(byte[] bytes) {
                return null;
            }
        };
        assertMessage(
                "not with serializer",
                () -> LegioConfig.builder()
                        .serializer(custom)
                        .registerType(Point.class, 100)
                        .build());
        assertMessage(
                "not with serializer",
                () -> LegioConfig.builder()
                        .serializer(custom)
                        .javaSerialization(false)
                        .build());
        assertEquals(custom, LegioConfig.builder().serializer(custom).build().serializer());
    }

    private static void assertMessage(String part, org.junit.jupiter.api.function.Executable call) {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call);
        assertTrue(e.getMessage().contains(part), () -> "expected \"" + part + "\" in: " + e.getMessage());
    }
}
