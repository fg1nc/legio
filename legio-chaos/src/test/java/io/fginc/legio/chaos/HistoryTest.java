package io.fginc.legio.chaos;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

final class HistoryTest {
    @Test
    void catchesAnomaliesPerKey() {
        History h = new History();
        h.add(new History.Event("a", "1", true, true));
        h.add(new History.Event("a", "1", false, true));
        h.add(new History.Event("b", "1", false, true));
        h.add(new History.Event("a", null, false, true));
        assertEquals(new History.Report(1, 3, 0, 1, 0, 1, 1), h.check());
    }

    @Test
    void uncertainWriteCanReplaceAnAcknowledgedValue() {
        History h = new History();
        h.add(new History.Event("a", "1", true, true));
        h.add(new History.Event("a", "2", true, false));
        h.add(new History.Event("a", "2", false, true));
        assertTrue(h.check().valid());
    }

    @Test
    void failedFinalReadIsInconclusive() {
        History h = new History();
        h.add(new History.Event("a", "1", true, true));
        h.add(new History.Event("a", "1", false, true));
        h.add(new History.Event("a", null, false, false));
        assertEquals(new History.Report(1, 1, 1, 0, 1, 0, 0), h.check());
        assertFalse(h.check().valid());
    }
}
