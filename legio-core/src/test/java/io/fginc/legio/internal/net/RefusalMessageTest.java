package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import io.fginc.legio.compute.ComputeMessages.TaskAnswer;
import io.fginc.legio.internal.data.DataMessages.Refused;
import io.fginc.legio.internal.data.DataMessages.Unavailable;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import org.junit.jupiter.api.Test;

class RefusalMessageTest {
    @Test
    void longAndMissingReasonsStillGiveTheCallerAnAnswer() throws IOException {
        String prefix = "界".repeat(3999);
        String longReason = prefix + "😀" + "界".repeat(30000);
        for (String reason : new String[] {"no room", longReason, null}) {
            String expected = reason == null ? "request refused" : reason.equals(longReason) ? prefix : reason;
            assertEquals(expected, roundTrip(new Refused(reason), Refused.TYPE).reason());
            assertEquals(
                    expected,
                    roundTrip(new Unavailable(2, 1, true, reason), Unavailable.TYPE)
                            .refusal());
            var encoded = new ByteArrayOutputStream();
            new TaskAnswer(false, reason).write(new DataOutputStream(encoded));
            TaskAnswer answer =
                    TaskAnswer.TYPE.reader().read(new io.fginc.legio.spi.BoundedInput(encoded.toByteArray()));
            assertFalse(answer.accepted());
            assertEquals(expected, answer.reason());
        }
        assertEquals(
                "", roundTrip(new Unavailable(2, 1, true, ""), Unavailable.TYPE).refusal());
    }

    private static <T extends Message> T roundTrip(T message, MessageType<T> type) throws IOException {
        var bytes = new ByteArrayOutputStream();
        var out = new DataOutputStream(bytes);
        message.write(out);
        out.writeUTF("next");
        var in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        T decoded = type.reader().read(in);
        assertEquals("next", in.readUTF());
        return decoded;
    }
}
