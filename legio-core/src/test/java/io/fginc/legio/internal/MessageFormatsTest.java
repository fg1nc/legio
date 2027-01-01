package io.fginc.legio.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.data.DataMessages.Backups;
import io.fginc.legio.internal.data.DataMessages.Discard;
import io.fginc.legio.internal.data.DataMessages.Dropped;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import io.fginc.legio.internal.data.DataMessages.WriteReceipt;
import io.fginc.legio.internal.data.DataMessages.Writer;
import io.fginc.legio.internal.data.EventStamp;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.internal.partition.EventMark;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.Versioned;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Every message type has its own code, and a message reads back as it was written, to its last byte:
 * {@code Messenger} refuses a message with bytes left. No encoding is pinned here: a release that
 * changes one raises {@code ClusterProtocol.NUMBER}.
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
    void aBackupOrARemovalOfAMemberWithoutFilteredListenersIsRead() throws IOException {
        EventMark mark = new EventMark(3, 8);
        EventStamp event = new EventStamp(mark, List.of(new EventStamp.Place("s", new EventMark(3, 2))));
        byte[] key = {1};
        Backup backup = new Backup("m", 4, 3, key, new Versioned(null, 5, "w"), event, null);
        Discard discard = new Discard(4, 3, List.of(new Dropped("m", key, 5, "w", true, event)));
        int places = Integer.BYTES + 2 + 1 + 2 * Long.BYTES; // what the older member does not write

        assertEquals(event, ((Backup) cut(backup, 0)).event());
        assertEquals(event, ((Discard) cut(discard, 0)).entries().getFirst().event());
        assertEquals(new EventStamp(mark, List.of()), ((Backup) cut(backup, places)).event());
        assertEquals(
                new EventStamp(mark, List.of()),
                ((Discard) cut(discard, places)).entries().getFirst().event());
    }

    @Test
    void theWritesOfAGroupKeepTheirEventAndReceipt() throws IOException {
        EventStamp event = new EventStamp(new EventMark(3, 8), List.of(new EventStamp.Place("s", new EventMark(3, 2))));
        var receipt = new WriteReceipt(new Writer("node", 4), 77, true, true);
        var first = new Backups.Write(new byte[] {1}, new Versioned(new byte[] {9}, 5, "w"), event, receipt);
        var second = new Backups.Write(new byte[] {2}, new Versioned(null, 6, "w"), EventStamp.NONE, null);
        byte[] bytes = MessageSamples.encode(new Backups("m", 4, 3, List.of(first, second)));
        Backups read = Backups.TYPE.reader().read(new DataInputStream(new ByteArrayInputStream(bytes)));
        assertEquals(List.of("m", 4, 3L), List.of(read.map(), read.partition(), read.epoch()));
        assertEquals(2, read.writes().size());
        assertArrayEquals(new byte[] {1}, read.writes().getFirst().key());
        assertArrayEquals(new byte[] {9}, read.writes().getFirst().value().value());
        assertEquals(event, read.writes().getFirst().event());
        assertEquals(receipt, read.writes().getFirst().receipt());
        assertArrayEquals(new byte[] {2}, read.writes().getLast().key());
        assertEquals(EventStamp.NONE, read.writes().getLast().event());
        assertEquals(null, read.writes().getLast().receipt());
    }

    private static Message cut(Message message, int missing) throws IOException {
        byte[] bytes = MessageSamples.encode(message);
        MessageType<?> type = message instanceof Backup ? Backup.TYPE : Discard.TYPE;
        return type.reader().read(new DataInputStream(new ByteArrayInputStream(bytes, 0, bytes.length - missing)));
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
