package io.fginc.legio.compute;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class CronTest {
    @Test
    void calendar() {
        check("0 9 29 2 *", "2096-02-29T09:00:00Z", "2104-02-29T09:00:00Z");
        check("*/10 0,30 9-17 * * 1-5", "2026-12-18T17:30:50Z", "2026-12-21T09:00:00Z");
        check("0 1 * * 7", "2026-12-19T23:59:59Z", "2026-12-20T01:00:00Z");
        assertThrows(IllegalArgumentException.class, () -> new Cron("0 0 30 2 *").next(0));
        assertThrows(IllegalArgumentException.class, () -> new Cron("*/0 * * * *"));
    }

    private void check(String cron, String from, String expected) {
        assertEquals(
                Instant.parse(expected).toEpochMilli(),
                new Cron(cron).next(Instant.parse(from).toEpochMilli()));
    }
}
