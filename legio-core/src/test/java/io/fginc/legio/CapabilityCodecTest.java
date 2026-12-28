package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.UncheckedIOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class CapabilityCodecTest {
    @Test
    void encodingDoesNotDependOnIterationOrder() {
        var a = new Capability("reader", 1);
        var b = new Capability("reader", 2);
        var required = new LinkedHashSet<>(List.of(a, b));
        byte[] bytes = Codec.encode(out -> Fields.writeCapabilities(out, required));
        assertArrayEquals(bytes, Codec.encode(out -> Fields.writeCapabilities(out, required.reversed())));
        assertEquals(required, Codec.decode(bytes, Fields::readCapabilities));
        assertEquals(
                Set.of(),
                Codec.decode(Codec.encode(out -> Fields.writeCapabilities(out, Set.of())), Fields::readCapabilities));
    }

    @Test
    void malformedRequirementsFailClosed() {
        for (String name : List.of("reader", "reader@2", "")) {
            byte[] bytes = Codec.encode(out -> {
                out.writeInt(2);
                out.writeUTF("reader");
                out.writeInt(1);
                out.writeUTF(name);
                out.writeInt(1);
            });
            assertThrows(UncheckedIOException.class, () -> Codec.decode(bytes, Fields::readCapabilities));
        }
        byte[] invalid = Codec.encode(out -> out.writeInt(Integer.MAX_VALUE));
        assertThrows(UncheckedIOException.class, () -> Codec.decode(invalid, Fields::readCapabilities));
    }
}
