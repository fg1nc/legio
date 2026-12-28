package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.data.Hints.Hint;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

class HintsTest {

    private static Hint hint(int i) {
        return new Hint("member", i % 271, "m", ByteBuffer.wrap(("k" + i).getBytes()));
    }

    @Test
    void aFullQueueDropsNewHintsAndKeepsTheOldest() {
        Hints hints = new Hints(Replication.MAX_HINTS);
        for (int i = 0; i < Replication.MAX_HINTS + 1_000; i++) hints.add(hint(i));
        assertEquals(Replication.MAX_HINTS, hints.size());
        assertFalse(hints.add(hint(Replication.MAX_HINTS + 5_000)));
        assertTrue(hints.add(hint(7)), "a hint already waiting is still accepted");
        assertEquals(hint(0), hints.take(1).getFirst());
    }

    @Test
    void aRetryTakesThousandsOfHintsAtOnce() {
        Hints hints = new Hints(Replication.MAX_HINTS);
        for (int i = 0; i < 10_000; i++) hints.add(hint(i));
        assertEquals(
                Replication.RETRY_BATCH, hints.take(Replication.RETRY_BATCH).size());
        assertEquals(10_000 - Replication.RETRY_BATCH, hints.size());
        assertTrue(Replication.RETRY_BATCH >= 1_000, "100 000 hints must drain within minutes");
    }

    @Test
    void duplicatesAreKeptOnce() {
        Hints hints = new Hints(4);
        hints.add(hint(1));
        hints.add(hint(1));
        assertEquals(1, hints.size());
    }
}
