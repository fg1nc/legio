package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

/** The seeds the three system properties give, the same for every scenario. */
class SeedsTest {

    private static long[] seeds(Map<String, String> properties, int defaultCount, int max) {
        return Seeds.seeds(properties::get, defaultCount, max).toArray();
    }

    @Test
    void withoutSettingsTheSeedsRunFromOne() {
        assertArrayEquals(new long[] {1, 2, 3, 4, 5}, seeds(Map.of(), Seeds.DEFAULT_SEEDS, Integer.MAX_VALUE));
    }

    @Test
    void theCountAndTheFirstSeedChooseTheRange() {
        assertArrayEquals(
                new long[] {1, 2, 3}, seeds(Map.of(Seeds.COUNT, "3"), Seeds.DEFAULT_SEEDS, Integer.MAX_VALUE));
        assertArrayEquals(
                new long[] {20261223001L, 20261223002L, 20261223003L},
                seeds(Map.of(Seeds.COUNT, "3", Seeds.FIRST, "20261223001"), Seeds.DEFAULT_SEEDS, Integer.MAX_VALUE));
    }

    @Test
    void aScenarioKeepsItsCap() {
        assertArrayEquals(
                new long[] {700, 701, 702, 703, 704}, seeds(Map.of(Seeds.COUNT, "1000", Seeds.FIRST, "700"), 5, 5));
    }

    @Test
    void oneSeedReplaysAloneWhateverTheRange() {
        assertArrayEquals(
                new long[] {20261223042L},
                seeds(
                        Map.of(Seeds.SINGLE, "20261223042", Seeds.COUNT, "1000", Seeds.FIRST, "7"),
                        Seeds.DEFAULT_SEEDS,
                        5));
    }

    @Test
    void theSeedsThatOnceFailedFollowTheRange() {
        assertArrayEquals(new long[] {1, 2, 496, 687}, withRegressions(Map.of(Seeds.COUNT, "2"), 496, 687));
        assertArrayEquals(
                new long[] {495, 496, 497, 687},
                withRegressions(Map.of(Seeds.COUNT, "3", Seeds.FIRST, "495"), 496, 687),
                "a seed of the range runs once");
        assertArrayEquals(new long[] {7}, withRegressions(Map.of(Seeds.SINGLE, "7"), 496, 687), "a replay runs alone");
    }

    private static long[] withRegressions(Map<String, String> properties, long... regressions) {
        return Seeds.seeds(properties::get, Seeds.DEFAULT_SEEDS, Integer.MAX_VALUE, regressions)
                .toArray();
    }

    @Test
    void theReplayCommandNamesThisTest() {
        String replay = Seeds.replay(42);
        assertTrue(
                replay.equals(
                        "./gradlew :legio-core:simTest --tests 'io.fginc.legio.sim.SeedsTest.theReplayCommandNamesThisTest'"
                                + " -Dlegio.sim.seed=42"),
                replay);
    }
}
