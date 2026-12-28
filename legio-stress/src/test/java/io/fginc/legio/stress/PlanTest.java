package io.fginc.legio.stress;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import org.junit.jupiter.api.Test;

class PlanTest {
    private static final MemoryPlan DEFAULT = new MemoryPlan(3, 4, 6144, 4, false);

    @Test
    void theRequestedSizeIsKeptWhenItFits() {
        assertSame(DEFAULT, DEFAULT.fit(3 * 6144 + 4096, 4096, false));
    }

    @Test
    void missingMemoryIsRefusedOrShrinksTheMachines() {
        var refused = assertThrows(IllegalStateException.class, () -> DEFAULT.fit(8000, 4096, false));
        assertTrue(refused.getMessage().contains("8000"), refused.getMessage());
        assertEquals(new MemoryPlan(3, 4, 4096, 3, true), DEFAULT.fit(3 * 4096 + 4096, 4096, true));
        assertThrows(IllegalStateException.class, () -> DEFAULT.fit(8000, 4096, true));
    }

    @Test
    void serversThatCannotFitInTheirMachineAreRefused() {
        assertThrows(
                IllegalArgumentException.class, () -> new MemoryPlan(3, 4, 3072, 4, false).fit(1_000_000, 0, false));
    }

    @Test
    void theSeedAloneDecidesTheFaults() {
        var kinds = List.of(Fault.Kind.values());
        var first = Fault.plan(kinds, true, 42, Duration.ofMinutes(25), Duration.ofMinutes(1), 3);
        assertEquals(first, Fault.plan(kinds, true, 42, Duration.ofMinutes(25), Duration.ofMinutes(1), 3));
        assertNotEquals(first, Fault.plan(kinds, true, 43, Duration.ofMinutes(25), Duration.ofMinutes(1), 3));
    }

    @Test
    void everyFaultHasItsSlotAndTwoDistinctMachines() {
        var slot = Duration.ofMinutes(5);
        for (long seed = 0; seed < 200; seed++) {
            var plan = Fault.plan(
                    List.of(Fault.Kind.values()), true, seed, slot.multipliedBy(5), Duration.ofMinutes(1), 3);
            var seen = EnumSet.noneOf(Fault.Kind.class);
            for (int i = 0; i < plan.size(); i++) {
                var fault = plan.get(i);
                seen.add(fault.kind());
                assertTrue(fault.at().compareTo(slot.multipliedBy(i)) >= 0);
                assertTrue(fault.at().compareTo(slot.multipliedBy(i).plusMinutes(1)) <= 0);
                assertTrue(fault.machine() >= 1 && fault.machine() <= 3);
                assertTrue(fault.other() >= 1 && fault.other() <= 3);
                assertNotEquals(fault.machine(), fault.other(), "seed " + seed);
            }
            assertEquals(EnumSet.allOf(Fault.Kind.class), seen);
        }
    }

    @Test
    void optionsAreCheckedByName() {
        var options = new Options(List.of("--duration", "2h", "--typo", "1"));
        assertEquals(Duration.ofHours(2), options.duration("duration", "30m"));
        assertThrows(IllegalArgumentException.class, options::done);
        assertThrows(IllegalArgumentException.class, () -> new Options(List.of("--alone")));
        assertEquals(Duration.ofSeconds(90), Options.parseDuration("90"));
    }

    @Test
    void theDefaultSettingsAreValid() {
        var settings = Stress.settings(new Options(List.of()), 1);
        settings.validate();
        assertEquals(Duration.ofMinutes(25), settings.plateau());
        assertEquals(5, settings.faults().size());
        assertEquals(List.of(), Stress.faults(List.of("none")));
        assertThrows(IllegalArgumentException.class, () -> Stress.faults(List.of("fire")));
    }
}
