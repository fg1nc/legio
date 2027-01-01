package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/** The time between two runs of the purge, by the number of entries it goes through. */
class ExpiryPauseTest {

    @Test
    void theRunsGetCloserAsTheEntriesGrow() {
        assertEquals(1_000, MapService.expiryPause(0));
        assertEquals(1_000, MapService.expiryPause(300_000));
        assertEquals(300, MapService.expiryPause(1_000_000));
        assertEquals(30, MapService.expiryPause(10_000_000));
        assertEquals(10, MapService.expiryPause(30_000_000));
        assertEquals(10, MapService.expiryPause(Long.MAX_VALUE), "at most a million entries per second");
    }
}
