package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class SpeculationBudgetTest {
    @Test
    void onlyUnfinishedCopiesConsumeTheRoundBudgetAcrossTicks() {
        var original = new Speculation.Task(0, -1, false, true);
        var running = new Speculation.Task(100, -1, true, false);
        var finished = new Speculation.Task(100, 150, true, false);
        assertEquals(0, Speculation.availableCopies(List.of(original), 0));
        assertEquals(0, Speculation.availableCopies(List.of(original, running), 1));
        assertEquals(1, Speculation.availableCopies(List.of(original, running, finished), 2));
        assertEquals(1, Speculation.availableCopies(List.of(original, finished), 1));
    }
}
