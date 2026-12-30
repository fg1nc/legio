package io.fginc.legio.dataset.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TaskContext;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * Two runs of one export put the same elements in the same partitions: where the rank of an element decides, no
 * stage is left for the engine to reshape, which it does only to stages whose inputs are all shuffles.
 */
class RepeatedWritePlanTest {

    private static final DatasetPlan REDUCED = new DatasetPlan.Exchange(
            new DatasetPlan.MapSource("sales", 8),
            Partitioning.hash(6),
            6,
            new DatasetPlan.Reduce((Dataset.BinaryOperator<Object>) (x, y) -> x));

    private record Nowhere() implements DataSink<Object> {
        @Override
        public void write(String writeId, int partition, Iterator<?> elements, TaskContext task) {}
    }

    private static StagePipeline.Write write(boolean chosen) {
        return new StagePipeline.Write(new Nowhere(), "w", chosen);
    }

    /** The stages the engine may reshape by the sizes of their blocks. */
    private static Set<Integer> adaptable(DatasetPlan root, StagePipeline.Sink action) {
        return StagePlanner.plan(root, action, id -> DatasetCache.Use.NONE, false, Set.of()).stages().stream()
                .filter(s -> s.inputs().stream().allMatch(JobPlan.ShuffleInput.class::isInstance))
                .map(JobPlan.Stage::id)
                .collect(Collectors.toSet());
    }

    @Test
    void aStageBeforeARoundRobinShuffleKeepsItsPartitionsWhenTheIdIsChosen() {
        for (DatasetPlan root : List.of(
                new DatasetPlan.Redistribute(REDUCED, 4),
                new DatasetPlan.Union(REDUCED, REDUCED),
                new DatasetPlan.Cached(new DatasetPlan.Redistribute(REDUCED, 4), "c"))) {
            assertFalse(adaptable(root, write(false)).isEmpty(), "an ordinary write adapts");
            assertTrue(StagePlanner.exact(root, write(true)));
            assertEquals(Set.of(), adaptable(root, write(true)));
            assertFalse(StagePlanner.exact(root, write(false)));
            assertFalse(StagePlanner.exact(root, new StagePipeline.Collect()));
        }
    }

    @Test
    void aPlanSpreadByKeyOnlyStillAdapts() {
        DatasetPlan twice = new DatasetPlan.Exchange(REDUCED, Partitioning.hash(3), 3, new DatasetPlan.Keep());
        assertFalse(StagePlanner.exact(twice, write(true)));
        assertEquals(adaptable(twice, write(false)), adaptable(twice, write(true)));
        assertEquals(Set.of(1), adaptable(twice, write(true)));
    }
}
