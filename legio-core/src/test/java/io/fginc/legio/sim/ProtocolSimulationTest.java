package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.net.FrameVersion;
import io.fginc.legio.internal.net.HandshakeException;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.util.Random;
import org.junit.jupiter.api.Test;

class ProtocolSimulationTest {
    @Test
    void rejectDamagedVersionBeforeReadingBody() {
        Seeds.check(sim -> {
            var random = new Random(sim.seed());
            byte[] frame = new byte[1 + random.nextInt(512)];
            random.nextBytes(frame);
            frame[0] = (byte) (sim.seed() % 2 == 0 ? 0 : 3 + random.nextInt(253));
            try (var in = new DataInputStream(new ByteArrayInputStream(frame))) {
                var error = assertThrows(HandshakeException.class, () -> FrameVersion.check((byte) 2, in));
                assertTrue(error.getMessage().contains("version " + Byte.toUnsignedInt(frame[0])));
            }
            try (var in = new DataInputStream(new ByteArrayInputStream(new byte[0]))) {
                assertThrows(EOFException.class, () -> FrameVersion.check((byte) 2, in));
            }
        });
    }
}
