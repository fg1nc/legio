package io.fginc.legio.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import io.fginc.legio.internal.data.DataMessages.MapResponse;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Every message type has its own code, and a message reads back as it was written. Until Legio is
 * first released, formats may change freely: no encoding is pinned here.
 */
class MessageFormatsTest {

    /** {@link MessageSamples#types} fails on a code used twice. */
    private static final Map<Integer, MessageType<?>> TYPES = MessageSamples.types();

    @Test
    void everyMessageTypeHasItsOwnCode() {
        assertFalse(TYPES.isEmpty());
        TYPES.forEach((id, type) -> assertEquals(id, type.id()));
    }

    @Test
    void allTenConsensusMessagesRemainInTheWireFormatChecks() {
        for (int id = 160; id <= 169; id++) {
            assertEquals(
                    io.fginc.legio.raft.RaftMessages.class, TYPES.get(id).type().getEnclosingClass());
        }
    }

    @Test
    void everyMessageReadsBackAsWritten() throws IOException {
        for (MessageType<?> type : TYPES.values()) {
            byte[] written = MessageSamples.encode(MessageSamples.sample(type));
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(written));
            Message read = type.reader().read(in);
            assertEquals(0, in.available(), "Bytes left after reading message " + type.id());
            assertArrayEquals(
                    written,
                    MessageSamples.encode(read),
                    "Message " + type.id() + " " + type.type().getSimpleName() + " read and written back differs");
        }
    }

    @Test
    void anOlderMapResponseHasNoKnownCacheLifetime() throws IOException {
        byte[] bytes = MessageSamples.encode(new MapResponse(true, new byte[] {1}, true, 7L, 123L));
        var input = new DataInputStream(new ByteArrayInputStream(bytes, 0, bytes.length - Long.BYTES));
        MapResponse response = MapResponse.TYPE.reader().read(input);
        assertEquals(7L, response.epoch());
        assertEquals(0L, response.cacheMillis());
        assertArrayEquals(new byte[] {1}, response.value());
    }

    @Test
    void anAppendedFieldIsReadOnlyWhenTheBodyHoldsIt() throws IOException {
        byte[] withField = {0, 0, 0, 0, 0, 0, 0, 9};
        assertEquals(
                9L, Wire.appended(new DataInputStream(new ByteArrayInputStream(withField)), in -> in.readLong(), 0L));
        assertEquals(
                0L, Wire.appended(new DataInputStream(new ByteArrayInputStream(new byte[0])), in -> in.readLong(), 0L));
    }
}
