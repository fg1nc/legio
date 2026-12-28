package io.fginc.legio.internal.time;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.Clock;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class HybridClockTest {

    /** Physical time set by hand. */
    private static final class ManualClock implements Clock {
        private volatile long millis;

        ManualClock(long millis) {
            this.millis = millis;
        }

        void set(long value) {
            millis = value;
        }

        @Override
        public long millis() {
            return millis;
        }

        @Override
        public long nanos() {
            return millis * 1_000_000;
        }
    }

    private final ManualClock physical = new ManualClock(1_000);
    private final HybridClock clock = new HybridClock(physical, Duration.ofSeconds(10));

    @Test
    void followsThePhysicalClockWhenItMoves() {
        assertEquals(HybridClock.of(1_000, 0), clock.now());
        physical.set(1_005);
        assertEquals(HybridClock.of(1_005, 0), clock.now());
    }

    @Test
    void countsEventsWithinOneMillisecond() {
        assertEquals(HybridClock.of(1_000, 0), clock.now());
        assertEquals(HybridClock.of(1_000, 1), clock.now());
        assertEquals(HybridClock.of(1_000, 2), clock.now());
    }

    @Test
    void neverGoesBackwardsWhenThePhysicalClockDoes() {
        physical.set(5_000);
        long before = clock.now();
        physical.set(2_000);
        long after = clock.now();
        assertTrue(after > before);
        assertEquals(5_000, HybridClock.physicalMillis(after));
        assertEquals(1, HybridClock.logical(after));

        physical.set(5_001);
        assertEquals(HybridClock.of(5_001, 0), clock.now());
    }

    @Test
    void aReceivedTimestampAheadMovesTheClockPastIt() {
        long remote = HybridClock.of(4_000, 7);
        assertEquals(HybridClock.of(4_000, 8), clock.update(remote));
        assertEquals(HybridClock.of(4_000, 9), clock.now(), "local events stay after the received one");
    }

    @Test
    void aReceivedTimestampBehindOnlyCountsAsAnEvent() {
        clock.now();
        assertEquals(HybridClock.of(1_000, 1), clock.update(HybridClock.of(10, 3)));
    }

    @Test
    void aReceivedTimestampBeyondTheMaximumDriftIsNotFollowed() {
        long farAhead = HybridClock.of(1_000 + Duration.ofSeconds(11).toMillis(), 0);
        long receipt = clock.update(farAhead);
        assertEquals(HybridClock.of(1_000, 0), receipt);
        assertTrue(clock.now() < farAhead);

        long withinDrift = HybridClock.of(1_000 + Duration.ofSeconds(10).toMillis(), 0);
        assertTrue(clock.update(withinDrift) > withinDrift);
    }

    @Test
    void aFullCounterCarriesIntoThePhysicalPart() {
        long last = HybridClock.of(1_000, 65_535);
        assertEquals(HybridClock.of(1_001, 0), clock.update(last));
        assertEquals(HybridClock.of(1_001, 1), clock.now());
    }

    @Test
    void timestampsFromConcurrentThreadsAreUnique() {
        Set<Long> seen = ConcurrentHashMap.newKeySet();
        IntStream.range(0, 8).parallel().forEach(t -> {
            for (int i = 0; i < 10_000; i++) {
                assertTrue(seen.add(i % 2 == 0 ? clock.now() : clock.update(HybridClock.of(1_000, i))));
            }
        });
        assertEquals(80_000, seen.size());
    }

    @Test
    void layoutRejectsValuesThatDoNotFit() {
        assertEquals(1_000, HybridClock.physicalMillis(HybridClock.of(1_000, 65_535)));
        assertEquals(65_535, HybridClock.logical(HybridClock.of(1_000, 65_535)));
        assertThrows(IllegalArgumentException.class, () -> HybridClock.of(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> HybridClock.of(1L << 47, 0));
        assertThrows(IllegalArgumentException.class, () -> HybridClock.of(0, 65_536));
        assertThrows(IllegalArgumentException.class, () -> new HybridClock(physical, Duration.ZERO));
    }
}
