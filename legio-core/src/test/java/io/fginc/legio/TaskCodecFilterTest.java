package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.serial.SerialFilter;
import java.io.InvalidClassException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Tasks, processors and errors are read through the node's allow list too. */
class TaskCodecFilterTest {

    @Test
    void aTaskCapturingAClassOutsideTheListIsRefused() throws Exception {
        Timestamp captured = new Timestamp(7);
        Mandatum<Long> task = context -> captured.getTime();
        byte[] bytes = TaskCodec.encode(task);
        InvalidClassException refused =
                assertThrows(InvalidClassException.class, () -> TaskCodec.decode(bytes, SerialFilter.DEFAULT));
        assertTrue(refused.getMessage().contains("java.sql.Timestamp"), refused.getMessage());

        @SuppressWarnings("unchecked")
        Mandatum<Long> read =
                (Mandatum<Long>) TaskCodec.decode(bytes, new SerialFilter(List.of("java.sql.Timestamp"), Set.of()));
        assertEquals(7L, read.call(null));
    }
}
