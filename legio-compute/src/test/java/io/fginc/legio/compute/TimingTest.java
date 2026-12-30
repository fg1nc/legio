package io.fginc.legio.compute;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.Schedule;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TimingTest {
    private static final Duration MINUTE = Duration.ofMinutes(1), HOUR = Duration.ofHours(1);

    @Test
    void eachModeHasItsText() {
        for (Schedule when : List.of(
                Schedule.after(Duration.ZERO),
                Schedule.after(Duration.ofMillis(1)),
                Schedule.cron("*/5 0-30 * * * *"),
                Schedule.fixedRate(MINUTE),
                Schedule.fixedRate(HOUR, Schedule.MIN_INTERVAL),
                Schedule.fixedDelay(Schedule.MAX_DELAY, Schedule.MAX_DELAY)))
            assertEquals(when, Schedule.parse(when.toString()));
        assertEquals("@rate PT1M PT1H", Schedule.fixedRate(HOUR, MINUTE).toString());
        assertEquals("@delay PT1M PT0S", Schedule.fixedDelay(MINUTE).toString());
        assertEquals("@once PT1M", Schedule.after(MINUTE).toString());
        assertEquals("0 1 * * *", Schedule.cron("0 1 * * *").toString());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "@",
                "@once",
                "@once soon",
                "@once -PT1S",
                "@once PT87600H0.001S",
                "@once PT0.0001S",
                "@rate PT5S",
                "@rate PT0.999S PT0S",
                "@delay PT0S PT0S",
                "@delay PT5S PT0S PT0S",
                "@daily"
            })
    void otherTextsAreRefused(String text) {
        assertThrows(IllegalArgumentException.class, () -> Schedule.parse(text));
    }

    @Test
    void theFirstDueTime() {
        assertEquals(1_500, Timing.first(Schedule.after(Duration.ofMillis(500)), 1_000));
        assertEquals(60_000, Timing.first(Schedule.cron("* * * * *"), 1_000));
        assertEquals(1_000, Timing.first(Schedule.fixedRate(MINUTE), 1_000));
        assertEquals(61_000, Timing.first(Schedule.fixedDelay(MINUTE, HOUR), 1_000));
        assertThrows(IllegalArgumentException.class, () -> Timing.first(Schedule.cron("60 * * * *"), 0));
    }

    /** A run due at 1 min ends at 3 min 30 s. */
    @Test
    void theNextDueTimeAfterALongRun() {
        assertEquals(120_000, Timing.next("* * * * *", 60_000, 210_000));
        assertEquals(120_000, Timing.next("@rate PT1M PT0S", 60_000, 210_000));
        assertEquals(270_000, Timing.next("@delay PT1M PT0S", 60_000, 210_000));
        assertThrows(IllegalArgumentException.class, () -> Timing.next("@once PT1M", 60_000, 210_000));
    }

    /** The due times up to now may have run elsewhere: the next one is in the future, on the same beat. */
    @Test
    void theDueTimeOfAResume() {
        assertEquals(240_000, Timing.resume("* * * * *", 60_000, 210_000));
        assertEquals(255_000, Timing.resume("@rate PT1M PT0S", 75_000, 210_000));
        assertEquals(270_000, Timing.resume("@rate PT1M PT0S", 90_000, 210_000), "strictly after now");
        assertEquals(270_000, Timing.resume("@delay PT1M PT0S", 60_000, 210_000));
        // The clock of the member that answers is behind the one that ran.
        assertEquals(135_000, Timing.resume("@rate PT1M PT0S", 75_000, 10_000));
    }
}
