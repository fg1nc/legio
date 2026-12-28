package io.fginc.legio.stream.client;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.stream.client.protocol.StreamWire;
import io.fginc.legio.stream.client.protocol.StreamWire.Start;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Set;
import org.junit.jupiter.api.Test;

class StreamWireTest {
    private static final String ID = "0123456789abcdef-member";

    @Test
    void startIsFramedAndCarriesTheRequiredContracts() {
        var start = new Start(
                ID, "watch", 3, Set.of(new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1)), new byte[] {
                    1, 2, 3
                });
        byte[] bytes = Codec.encode(start::write);
        var read = Codec.decodeExact(bytes, Start::read);
        assertEquals(start.required(), read.required());
        assertEquals(start.id(), read.id());
        assertEquals(start.parallelism(), read.parallelism());
        assertArrayEquals(start.plan(), read.plan());
        for (int length : new int[] {bytes.length - 1, bytes.length + 1}) {
            assertThrows(
                    UncheckedIOException.class, () -> Codec.decodeExact(Arrays.copyOf(bytes, length), Start::read));
        }
    }

    @Test
    void cannotStartAReservedJobOrPassAnInvalidPlan() {
        assertThrows(IllegalArgumentException.class, () -> new Start("plan/" + ID, "job", 1, Set.of(), new byte[] {1}));
        assertThrows(IllegalArgumentException.class, () -> new Start(ID, "job", -1, Set.of(), new byte[] {1}));
        assertThrows(IllegalArgumentException.class, () -> new Start(ID, "job", 1, Set.of(), new byte[0]));
    }

    @Test
    void anErrorOrInvalidCountIsNotAnEmptyJobList() {
        var rejected = StreamWire.failure("no worker");
        assertThrows(LegioException.class, () -> StreamWire.reply(rejected, StreamWire::readJobs));
        var excessive = StreamWire.success(10, out -> out.writeInt(Integer.MAX_VALUE));
        assertThrows(UncheckedIOException.class, () -> StreamWire.reply(excessive, StreamWire::readJobs));
    }
}
