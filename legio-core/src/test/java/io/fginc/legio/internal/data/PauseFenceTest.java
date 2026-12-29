package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class PauseFenceTest {

    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);

    private static final class ManualClock implements Clock {
        long nanos = 1_000;

        @Override
        public long millis() {
            return nanos / 1_000_000;
        }

        @Override
        public long nanos() {
            return nanos;
        }

        void advance(Duration d) {
            nanos += d.toNanos();
        }
    }

    @Test
    void nothingIsFencedBeforeTheFirstTick() {
        var clock = new ManualClock();
        var fence = new PauseFence(clock, CALL_TIMEOUT);
        clock.advance(Duration.ofMinutes(1));
        assertFalse(fence.fenced());
    }

    @Test
    void aPauseShorterThanTheCallTimeoutChangesNothing() {
        var clock = new ManualClock();
        var fence = new PauseFence(clock, CALL_TIMEOUT);
        fence.tick();
        clock.advance(Duration.ofMillis(4_999));
        assertFalse(fence.fenced());
        fence.tick();
        assertFalse(fence.fenced());
    }

    @Test
    void aStopOfTheCallTimeoutFencesBeforeAndAfterTheNextTickUntilTheCallTimeoutAfterIt() {
        var clock = new ManualClock();
        var fence = new PauseFence(clock, CALL_TIMEOUT);
        fence.tick();
        clock.advance(Duration.ofSeconds(18));
        assertTrue(fence.fenced(), "a request served before the timers ran again");
        fence.tick();
        assertTrue(fence.fenced(), "the stop is recorded");
        for (int i = 0; i < 19; i++) {
            clock.advance(Duration.ofMillis(250));
            fence.tick();
            assertTrue(fence.fenced(), "within callTimeout after the stop");
        }
        clock.advance(Duration.ofMillis(250));
        fence.tick();
        assertFalse(fence.fenced(), "callTimeout after the stop");
    }

    @Test
    void ticksRunFourTimesPerCallTimeoutWithinBounds() {
        assertEquals(Duration.ofMillis(250), PauseFence.period(CALL_TIMEOUT));
        assertEquals(Duration.ofMillis(25), PauseFence.period(Duration.ofMillis(100)));
        assertEquals(Duration.ofNanos(2_500_000), PauseFence.period(Duration.ofMillis(10)));
    }

    @Test
    void shortCallTimeoutsFenceOnlyAfterAMissedInterval() {
        for (int millis : new int[] {1, 5, 10, 11}) {
            var clock = new ManualClock();
            var timeout = Duration.ofMillis(millis);
            var period = PauseFence.period(timeout);
            var fence = new PauseFence(clock, timeout);
            fence.tick();
            for (int tick = 0; tick < 100; tick++) {
                clock.advance(period);
                assertFalse(fence.fenced());
                fence.tick();
                assertFalse(fence.fenced());
            }
            clock.advance(timeout);
            assertTrue(fence.fenced());
            fence.tick();
            assertTrue(fence.fenced());
            for (int tick = 0; tick < 4; tick++) {
                clock.advance(period);
                fence.tick();
            }
            assertFalse(fence.fenced());
        }
    }
}
