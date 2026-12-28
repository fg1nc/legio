package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.Manifest.Counts;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.engine.EngineHost;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class ManifestTest {
    private static final class Slot implements EngineHost.Registry {
        private byte[] value;
        private volatile boolean minority;
        private final CountDownLatch blocked = new CountDownLatch(1);
        private boolean loseReply;

        @Override
        public byte[] read(String key) {
            if (minority) {
                blocked.countDown();
                throw new LegioException("no quorum");
            }
            return value;
        }

        @Override
        public boolean compareAndSet(String key, byte[] expected, byte[] next, boolean pending) {
            if (minority) throw new LegioException("no quorum");
            if (!Arrays.equals(expected, value)) return false;
            value = next;
            if (loseReply) {
                loseReply = false;
                throw new LegioException("reply lost");
            }
            return true;
        }

        @Override
        public List<String> keys(boolean activeOnly) {
            throw new UnsupportedOperationException();
        }
    }

    @Test
    void takeoverResumesAtCommittedPrefixAndRejectsLatePublications() throws Exception {
        var slot = new Slot();
        var a = new Mandates(slot, "A");
        var b = new Mandates(slot, "B");
        var first = Manifest.acquire(a, "job", 4, "one", null, root -> 256);
        slot.loseReply = true;
        var prefix = Manifest.publish(a, first, 260, "page", false, 3, 7);
        assertEquals(2, prefix.revision());
        assertThrows(IllegalStateException.class, () -> Manifest.publish(a, first, 260, "other", false, 0, 7));
        var second = Manifest.acquire(b, "job", 4, "two", null, root -> 256);
        assertEquals(2, second.mandate());
        assertEquals(new Manifest(260, "page", "two", 1, new Counts(2, 3, 256, 7)), Manifest.of(second));
        assertThrows(IllegalStateException.class, () -> Manifest.verify(a, prefix));
        assertThrows(IllegalStateException.class, () -> Manifest.publish(a, prefix, 300, "late", true, 0, 7));
        var last = Manifest.publish(b, second, 300, "done", true, 0, 7);
        assertFalse(last.active());
        var replay = Manifest.acquire(a, "job", 4, "three", null, root -> 256);
        assertEquals(last.revision(), replay.revision());
        assertEquals(Manifest.of(last), Manifest.of(replay));
    }

    @Test
    void attemptsWithoutASegmentAreLimited() throws Exception {
        var slot = new Slot();
        var a = new Mandates(slot, "A");
        var entry = Manifest.acquire(a, "job", 0, "first", null, root -> 256);
        for (int i = 1; i < Manifest.MAX_IDLE; i++) entry = Manifest.retry(a, entry, "retry-" + i, null, root -> 256);
        var last = entry;
        var stopped =
                assertThrows(IllegalStateException.class, () -> Manifest.retry(a, last, "more", null, root -> 256));
        assertTrue(stopped.getMessage().contains("10 attempts"), stopped.getMessage());
        assertThrows(IllegalStateException.class, () -> Manifest.acquire(a, "job", 0, "more", null, root -> 256));

        // A segment, or someone who asks again, allows new attempts.
        entry = Manifest.publish(a, last, 256, "page", false, 0, 7);
        assertEquals(0, Manifest.of(entry).idle());
        // The first attempt had nothing before it, and each of the next ones computed 256 indices again.
        var spent = new Counts(Manifest.MAX_IDLE + 1, 0, 256L * Manifest.MAX_IDLE, 7);
        entry = Manifest.retry(a, entry, "after", null, root -> 256);
        assertEquals(new Manifest(256, "page", "after", 1, spent), Manifest.of(entry));
        assertEquals(new Manifest(256, "page", "", 0, spent), Manifest.of(entry).renewed());

        // An attempt replaced meanwhile does not take the batch back.
        var replaced = entry;
        Manifest.acquire(new Mandates(slot, "B"), "job", 0, "other", null, root -> 256);
        assertThrows(IllegalStateException.class, () -> Manifest.retry(a, replaced, "late", null, root -> 256));
    }

    @Test
    void isolatedOwnerCannotAdvanceAndMustRecheckItsMandate() throws Exception {
        var slot = new Slot();
        var a = new Mandates(slot, "A");
        var first = Manifest.acquire(a, "job", 0, "one", null, root -> 256);
        slot.minority = true;
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var pending = pool.submit(() -> Manifest.publish(a, first, 10, "page", true, 0, 7));
            try {
                assertTrue(slot.blocked.await(5, TimeUnit.SECONDS));
                assertFalse(pending.isDone());
            } finally {
                slot.minority = false;
            }
            assertEquals(2, pending.get().revision());
        }
    }
}
