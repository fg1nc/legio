package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.dataset.api.DatasetOptions;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SpeculationBudgetTest {
    @Test
    void theLimitIsUnsetByDefaultAndTheEnvironmentCanDisableOrSetIt() {
        var builder = LegioConfig.builder();
        var key = DatasetOptions.MAX_SPECULATIVE_COPIES;
        var options = new DatasetOptions();
        String name = "LEGIO_DATASET_MAX_SPECULATIVE_COPIES";
        assertNull(builder.option(key));
        options.configure(builder, Map.of());
        assertNull(builder.option(key));
        options.configure(builder, Map.of(name, "0"));
        assertEquals(0, builder.option(key));
        options.configure(builder, Map.of(name, "3"));
        assertEquals(3, builder.option(key));
        assertThrows(IllegalArgumentException.class, () -> options.configure(builder, Map.of(name, "-1")));
        assertEquals(3, builder.option(key));
    }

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
