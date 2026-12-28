package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobPlan.MapInput;
import io.fginc.legio.dataset.api.JobPlan.Partitioning;
import io.fginc.legio.dataset.api.JobPlan.ResultOutput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleInput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleOutput;
import io.fginc.legio.dataset.api.JobPlan.SliceInput;
import io.fginc.legio.dataset.api.JobPlan.Stage;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Tasks go where their input is, without piling up on one member. */
class LocalityPlacementTest {

    private static final Member A = member(1);
    private static final Member B = member(2);
    private static final Member C = member(3);
    private static final List<Member> MEMBERS = List.of(A, B, C);
    private static final int PARTITIONS = 6;

    private final LocalityPlacement placement = new LocalityPlacement();

    /** Map stage 0 (6 partitions) writes shuffle 0, read by result stage 1 (6 partitions). */
    private static JobPlan plan(boolean likeMaps) {
        return new JobPlan(List.of(
                new Stage(
                        0,
                        PARTITIONS,
                        List.of(new MapInput("m")),
                        new ShuffleOutput(0, new Partitioning(likeMaps, PARTITIONS)),
                        new byte[0]),
                new Stage(1, PARTITIONS, List.of(new ShuffleInput(0)), new ResultOutput(), new byte[0])));
    }

    /** Partition p's primary: A, B, C, A, B, C. */
    private static final IntFunction<Member> PRIMARY = p -> MEMBERS.get(p % 3);

    @Test
    void aStageReadingMapsRunsOnThePrimaries() {
        JobPlan plan = plan(true);
        Map<Integer, Member> where =
                placed(placement.assign(plan.stages().get(0), range(PARTITIONS), view(plan, Map.of(), 1)));

        for (int p = 0; p < PARTITIONS; p++) {
            assertEquals(PRIMARY.apply(p), where.get(p), "partition " + p);
        }
    }

    @Test
    void aReduceTaskRunsWhereMostOfItsBytesAre() {
        JobPlan plan = plan(false);
        // Map output q, on the member that ran it, holds 100 bytes of reduce partition (q + 1) % 6,
        // and 1 byte of every other one.
        Map<Integer, TaskDone> outputs = new TreeMap<>();
        for (int q = 0; q < PARTITIONS; q++) {
            long[] sizes = new long[PARTITIONS];
            java.util.Arrays.fill(sizes, 1);
            sizes[(q + 1) % PARTITIONS] = 100;
            outputs.put(q, done(PRIMARY.apply(q), sizes));
        }

        Map<Integer, Member> where =
                placed(placement.assign(plan.stages().get(1), range(PARTITIONS), view(plan, Map.of(0, outputs), 2)));

        for (int p = 0; p < PARTITIONS; p++) {
            assertEquals(PRIMARY.apply(p + PARTITIONS - 1), where.get(p), "partition " + p);
        }
    }

    @Test
    void aMemberHoldingEveryByteTakesAtMostTwiceItsShare() {
        JobPlan plan = plan(false);
        Map<Integer, TaskDone> outputs = new TreeMap<>();
        for (int q = 0; q < PARTITIONS; q++) {
            long[] sizes = new long[PARTITIONS];
            java.util.Arrays.fill(sizes, 10 + q);
            outputs.put(q, done(A, sizes));
        }

        Map<Integer, Member> where =
                placed(placement.assign(plan.stages().get(1), range(PARTITIONS), view(plan, Map.of(0, outputs), 1)));

        Map<Member, Integer> load = new HashMap<>();
        where.values().forEach(m -> load.merge(m, 1, Integer::sum));
        assertEquals(4, load.get(A), "twice its share of 6 partitions over 3 members");
        assertEquals(2, load.get(B) + load.get(C));
        assertEquals(PARTITIONS, where.size());
    }

    @Test
    void withoutSizesAShuffleLikeTheMapsRunsOnThePrimaries() {
        JobPlan plan = plan(true);
        Map<Integer, TaskDone> outputs = new TreeMap<>();
        for (int q = 0; q < PARTITIONS; q++) {
            outputs.put(q, done(A, new long[0]));
        }

        Map<Integer, Member> where =
                placed(placement.assign(plan.stages().get(1), range(PARTITIONS), view(plan, Map.of(0, outputs), 1)));

        for (int p = 0; p < PARTITIONS; p++) {
            assertEquals(PRIMARY.apply(p), where.get(p), "partition " + p);
        }
    }

    @Test
    void slicesAndHashShufflesOfUnknownSizesAreSpreadEvenly() {
        JobPlan slices = new JobPlan(List.of(new Stage(
                0,
                PARTITIONS,
                List.of(new SliceInput(IntStream.range(0, PARTITIONS)
                        .mapToObj(i -> List.<byte[]>of())
                        .toList())),
                new ResultOutput(),
                new byte[0])));
        assertEvenlySpread(
                placed(placement.assign(slices.stages().get(0), range(PARTITIONS), view(slices, Map.of(), 1))));

        JobPlan hash = plan(false);
        Map<Integer, TaskDone> outputs = new TreeMap<>();
        for (int q = 0; q < PARTITIONS; q++) {
            outputs.put(q, done(A, new long[0]));
        }
        assertEvenlySpread(
                placed(placement.assign(hash.stages().get(1), range(PARTITIONS), view(hash, Map.of(0, outputs), 1))));
    }

    @Test
    void aMemberThatLeftIsNeverChosenAndTasksFollowTheParallelism() {
        JobPlan plan = plan(false);
        Map<Integer, TaskDone> outputs = new TreeMap<>();
        for (int q = 0; q < PARTITIONS; q++) {
            long[] sizes = new long[PARTITIONS];
            java.util.Arrays.fill(sizes, 5);
            outputs.put(q, done(C, sizes));
        }
        TaskPlacement.View view = new TaskPlacement.View(List.of(A, B), PRIMARY, Map.of(0, outputs), plan, 2);

        List<TaskPlacement.Assignment> assignments =
                placement.assign(plan.stages().get(1), range(PARTITIONS), view);

        Map<Integer, Member> where = placed(assignments);
        assertEquals(PARTITIONS, where.size());
        assertTrue(where.values().stream().noneMatch(C::equals));
        assertEquals(4, assignments.size(), "two tasks on each of the two members");
    }

    private static void assertEvenlySpread(Map<Integer, Member> where) {
        Map<Member, Integer> load = new HashMap<>();
        where.values().forEach(m -> load.merge(m, 1, Integer::sum));
        assertEquals(Map.of(A, 2, B, 2, C, 2), load);
    }

    private static TaskPlacement.View view(JobPlan plan, Map<Integer, Map<Integer, TaskDone>> done, int parallelism) {
        return new TaskPlacement.View(MEMBERS, PRIMARY, done, plan, parallelism);
    }

    private static Map<Integer, Member> placed(List<TaskPlacement.Assignment> assignments) {
        Map<Integer, Member> where = new TreeMap<>();
        for (TaskPlacement.Assignment a : assignments) {
            for (int p : a.partitions()) {
                assertEquals(null, where.put(p, a.member()), "partition " + p + " placed twice");
            }
        }
        return where;
    }

    private static TaskDone done(Member member, long[] sizes) {
        return new TaskDone(member, 1, sizes, null, null);
    }

    private static List<Integer> range(int n) {
        return new ArrayList<>(IntStream.range(0, n).boxed().toList());
    }

    private static Member member(int i) {
        return new Member("00000000-0000-4000-8000-00000000000" + i, "10.0.0." + i, 5701, false);
    }
}
