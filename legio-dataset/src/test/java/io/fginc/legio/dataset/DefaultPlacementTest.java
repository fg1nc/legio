package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.JobPlan;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DefaultPlacementTest {
    private static final Member A = member(1);
    private static final Member B = member(2);
    private static final Member OTHER = member(3);
    private static final JobPlan PLAN = new JobPlan(List.of(
            new JobPlan.Stage(
                    0,
                    6,
                    List.of(new JobPlan.MapInput("m")),
                    new JobPlan.ShuffleOutput(0, new JobPlan.Partitioning(false, 6)),
                    new byte[0]),
            new JobPlan.Stage(1, 6, List.of(new JobPlan.ShuffleInput(0)), new JobPlan.ResultOutput(), new byte[0])));
    private final DefaultPlacement placement = new DefaultPlacement();

    private static Member member(int i) {
        return new Member("00000000-0000-4000-8000-00000000000" + i, "10.0.0." + i, 5701, false);
    }

    @Test
    void keepsEligiblePrimariesAndDefersPartitionsWithNoPrimary() {
        var view = new TaskPlacement.View(
                List.of(A, B),
                p -> switch (p) {
                    case 0 -> B;
                    case 1 -> null;
                    default -> OTHER;
                },
                Map.of(),
                PLAN,
                1);
        var tasks = placement.assign(PLAN.stages().getFirst(), List.of(0, 1, 2, 3), view);
        assertEquals(
                List.of(B, A),
                tasks.stream().map(TaskPlacement.Assignment::member).toList());
        assertArrayEquals(new int[] {0, 3}, tasks.getFirst().partitions());
        assertArrayEquals(new int[] {2}, tasks.getLast().partitions());
    }

    @Test
    void dividesOnlyTheRemainingShufflePartitionsIntoContiguousTasks() {
        var view = new TaskPlacement.View(List.of(A, B), p -> OTHER, Map.of(), PLAN, 2);
        var tasks = placement.assign(PLAN.stages().getLast(), List.of(0, 2, 3, 4, 5), view);
        assertEquals(
                List.of(A, A, B, B),
                tasks.stream().map(TaskPlacement.Assignment::member).toList());
        assertArrayEquals(new int[] {0}, tasks.get(0).partitions());
        assertArrayEquals(new int[] {2, 3}, tasks.get(1).partitions());
        assertArrayEquals(new int[] {4}, tasks.get(2).partitions());
        assertArrayEquals(new int[] {5}, tasks.get(3).partitions());
    }

    @Test
    void bothStagesWaitUntilThereIsAWorker() {
        var view = new TaskPlacement.View(List.of(), p -> A, Map.of(), PLAN, 1);
        for (var stage : PLAN.stages()) {
            assertTrue(placement.assign(stage, List.of(1), view).isEmpty());
        }
    }
}
