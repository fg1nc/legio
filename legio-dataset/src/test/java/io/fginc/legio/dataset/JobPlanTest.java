package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.ShuffleStore.OutputId;
import io.fginc.legio.dataset.api.DatasetEngine;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobPlan.BroadcastInput;
import io.fginc.legio.dataset.api.JobPlan.MapInput;
import io.fginc.legio.dataset.api.JobPlan.Partitioning;
import io.fginc.legio.dataset.api.JobPlan.ResultOutput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleInput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleOutput;
import io.fginc.legio.dataset.api.JobPlan.SliceInput;
import io.fginc.legio.dataset.api.JobPlan.Stage;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Job plans and states survive their encoding; the shuffle store keeps each output apart. */
class JobPlanTest {

    private static final Member MEMBER = new Member("3f2a9c1e-0000-4000-8000-000000000001", "10.0.0.11", 5701, false);

    private static final Set<Capability> INPUT =
            Set.of(new Capability("dataset.reader", 2), new Capability("files", 1));

    private static JobPlan twoStages() {
        return new JobPlan(List.of(
                new Stage(
                        0,
                        2,
                        List.of(new SliceInput(List.of(List.of(new byte[] {1}), List.of(new byte[] {2}, new byte[0])))),
                        new ShuffleOutput(0, new Partitioning(false, 3)),
                        new byte[] {9, 8},
                        INPUT),
                new Stage(1, 3, List.of(new ShuffleInput(0)), new ResultOutput(), new byte[] {7})));
    }

    @Test
    void onlyExplicitlyPurePlansAllowSpeculationAfterTakeover() {
        var stages = twoStages().stages();
        for (var lines : List.of(List.<String>of(), List.of("map", "reduce"))) {
            var legacy = new JobPlan(stages, lines).encode();
            assertEquals(2, legacy[0]);
            assertFalse(JobPlan.decode(legacy).pureFunctions());
            var declared = new JobPlan(stages, lines, true).encode();
            var restored = JobPlan.decode(declared);
            assertTrue(restored.pureFunctions());
            assertEquals(lines, restored.explanations());
            assertArrayEquals(declared, restored.encode());
        }
    }

    @Test
    void aPlanReadsBackAsItWasWritten() {
        JobPlan plan = twoStages();
        JobPlan read = JobPlan.decode(plan.encode());

        assertEquals(2, read.stages().size());
        Stage first = read.stages().get(0);
        assertEquals(INPUT, first.requirements());
        assertEquals(Set.of(), read.resultStage().requirements());
        assertArrayEquals(plan.encode(), read.encode());
        assertEquals(2, first.partitions());
        assertEquals(new ShuffleOutput(0, new Partitioning(false, 3)), first.output());
        assertArrayEquals(new byte[] {9, 8}, first.pipeline());
        List<List<byte[]>> slices = ((SliceInput) first.inputs().get(0)).slices();
        assertArrayEquals(new byte[] {2}, slices.get(1).get(0));
        assertEquals(0, slices.get(1).get(1).length);
        assertEquals(List.of(new ShuffleInput(0)), read.stages().get(1).inputs());
        assertEquals(read.stages().get(0).id(), read.writerOf(0).id());
        assertEquals(1, read.resultStage().id());
        assertEquals(List.of(0), read.resultStage().shufflesRead());
    }

    @Test
    void aTaskCarriesOnlyTheSlicesOfItsPartitions() {
        List<List<byte[]>> slices = new ArrayList<>();
        for (int p = 0; p < 100; p++) {
            slices.add(List.of(new byte[10_000]));
        }
        Stage stage = new Stage(0, 100, List.of(new SliceInput(slices)), new ResultOutput(), new byte[] {7}, INPUT);
        TaskSpec spec = new TaskSpec("job", "coordinator", stage, new int[] {3, 42}, 1, List.of(List.of()));

        byte[] encoded = spec.encode();
        assertTrue(encoded.length < 25_000, "two slices of 10 000 bytes, not 100: " + encoded.length + " bytes");
        assertEquals(INPUT, TaskSpec.decode(encoded).stage().requirements());
        List<List<byte[]>> carried =
                ((SliceInput) TaskSpec.decode(encoded).stage().inputs().get(0)).slices();
        assertEquals(100, carried.size());
        assertEquals(10_000, carried.get(3).get(0).length);
        assertEquals(10_000, carried.get(42).get(0).length);
        assertEquals(List.of(), carried.get(4));
    }

    @Test
    void olderPlansAndTaskOutcomesNeedNoDiagnosticsTrailer() {
        var old = twoStages();
        assertTrue(JobPlan.decode(old.encode()).explanations().isEmpty());
        var plan = new JobPlan(old.stages(), List.of("a".repeat(90000), "reduce"));
        var lines = JobPlan.decode(plan.encode()).explanations();
        assertEquals(2048, lines.getFirst().length());
        assertEquals("reduce", lines.getLast());

        var batch = TaskOutcome.encode(
                List.of(new TaskOutcome.NotServed(2), new TaskOutcome.Done(1, new long[] {10}, null, null, 123, 7)));
        var done = (TaskOutcome.Done) TaskOutcome.decode(batch).getLast();
        assertEquals(123, done.durationMicros());
        assertEquals(7, done.receivedBytes());
        byte[] unmeasured = java.util.Arrays.copyOf(batch, batch.length - 2 * Long.BYTES);
        done = (TaskOutcome.Done) TaskOutcome.decode(unmeasured).getLast();
        assertEquals(-1, done.durationMicros());
        assertEquals(-1, done.receivedBytes());
    }

    @Test
    void metricsSurviveTakeoverAndRetirementWithoutTheAttemptBitmap() {
        var round = new StageMetrics.Round(StageMetrics.UNKNOWN, 1000);
        round.launch(new int[] {0, 1, 2, 3, 4});
        for (int p = 0; p < 5; p++) {
            var unit = new Adaptation.Unit(p, new int[] {20}, p, 5);
            round.accepted(new TaskOutcome.Done(p, new long[] {8, 2}, null, null, 100 + p, 3), unit);
        }
        var state = JobState.start("a", "t", 100, 40).withMetrics(0, round.snapshot(901000));
        var taken = JobState.decode(state.encode()).withOwner("b", "u", 200, 80);
        var retry = new StageMetrics.Round(taken.metrics().get(0), 0);
        retry.launch(new int[] {1, 2});
        var completed =
                taken.withMetrics(0, retry.snapshot(100000)).succeeded(100).withoutResults();
        var summary = JobState.decode(completed.encode()).metrics().get(0);
        assertEquals(1000, summary.durationMicros());
        assertEquals(50, summary.shuffleBytes());
        assertEquals(15, summary.receivedBytes());
        assertEquals(2, summary.retries());
        assertEquals(0, summary.launched().length);
        assertEquals(3, summary.slowest().size());
        assertEquals(
                new DatasetEngine.SlowTask(4, 20, 1, 4, 5, 104),
                summary.slowest().getFirst());
        assertEquals(
                summary.slowest(),
                JobState.decode(taken.failed("x", null, 100).encode())
                        .metrics()
                        .get(0)
                        .slowest());
    }

    @Test
    void aPlanRefusesAShuffleReadBeforeItIsWrittenOrAResultBeforeTheEnd() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new JobPlan(
                        List.of(new Stage(0, 1, List.of(new ShuffleInput(0)), new ResultOutput(), new byte[0]))));
        assertThrows(
                IllegalArgumentException.class,
                () -> new JobPlan(List.of(
                        new Stage(0, 1, List.of(new MapInput("m")), new ResultOutput(), new byte[0]),
                        new Stage(1, 1, List.of(new MapInput("m")), new ResultOutput(), new byte[0]))));
        assertThrows(
                IllegalArgumentException.class,
                () -> new JobPlan(List.of(
                        new Stage(
                                0,
                                2,
                                List.of(new MapInput("m")),
                                new ShuffleOutput(0, new Partitioning(false, 3)),
                                new byte[0]),
                        new Stage(1, 2, List.of(new ShuffleInput(0)), new ResultOutput(), new byte[0]))));
    }

    @Test
    void aStageReadsAMapOrSomeKeysOfIt() {
        List<JobPlan.Input> inputs = List.of(
                new MapInput("all"),
                new MapInput("some", List.of(new byte[] {1, -2}, new byte[0])),
                new MapInput("none", List.of()));
        var plan = new JobPlan(List.of(new Stage(0, 1, inputs, new ResultOutput(), new byte[0])));
        List<MapInput> read = JobPlan.decode(plan.encode()).resultStage().inputs().stream()
                .map(MapInput.class::cast)
                .toList();
        assertEquals(
                List.of("all", "some", "none"), read.stream().map(MapInput::map).toList());
        assertNull(read.get(0).keys());
        assertEquals(2, read.get(1).keys().size());
        assertArrayEquals(new byte[] {1, -2}, read.get(1).keys().getFirst());
        assertEquals(List.of(), read.get(2).keys());
    }

    @Test
    void aStageReadsAWholeShuffleOnlyOfOnePartitionWrittenBefore() {
        JobPlan plan = broadcast(1);
        Stage read = JobPlan.decode(plan.encode()).resultStage();
        assertEquals(List.of(new MapInput("m"), new BroadcastInput(0, 500_000_000L)), read.inputs());
        assertEquals(List.of(new BroadcastInput(0, 500_000_000L)), read.broadcastsRead());
        assertEquals(List.of(), read.shufflesRead(), "no partition of a shuffle");

        assertThrows(IllegalArgumentException.class, () -> broadcast(2));
        assertThrows(
                IllegalArgumentException.class,
                () -> new JobPlan(
                        List.of(new Stage(0, 1, List.of(new BroadcastInput(0, 1)), new ResultOutput(), new byte[0]))));
        assertThrows(IllegalArgumentException.class, () -> new BroadcastInput(0, 0));
        assertThrows(IllegalArgumentException.class, () -> new BroadcastInput(0, (1L << 30) + 1));
    }

    private static JobPlan broadcast(int partitions) {
        return new JobPlan(List.of(
                new Stage(
                        0,
                        2,
                        List.of(new MapInput("small")),
                        new ShuffleOutput(0, new Partitioning(false, partitions)),
                        new byte[] {1}),
                new Stage(
                        1,
                        4,
                        List.of(new MapInput("m"), new BroadcastInput(0, 500_000_000L)),
                        new ResultOutput(),
                        new byte[] {2})));
    }

    @Test
    void hashPartitionsSpreadKeysOverEveryPartition() {
        Partitioning partitioning = new Partitioning(false, 4);
        boolean[] used = new boolean[4];
        for (int i = 0; i < 200; i++) {
            int p = partitioning.hashPartition(("key-" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertTrue(p >= 0 && p < 4);
            used[p] = true;
        }
        assertArrayEquals(new boolean[] {true, true, true, true}, used);
    }

    @Test
    void aStateReadsBackWithWhatIsDone() {
        TaskDone done = new TaskDone(MEMBER, 5, new long[] {10, 0, 3}, new ResultStore.Part(77, 3), null);
        JobState state = JobState.start("owner", "token", 100, 50).withDone(Map.of(0, Map.of(1, done)), 60);

        JobState read = JobState.decode(state.encode());

        assertEquals("owner", read.owner());
        assertEquals(100, read.leaseUntil());
        assertEquals(60, read.updated());
        assertEquals(JobState.Status.RUNNING, read.status());
        TaskDone back = read.done(0).get(1);
        assertEquals(MEMBER, back.member());
        assertEquals(5, back.attempt());
        assertEquals(0, back.sizes().length, "sizes stay with the coordinator");
        assertEquals(new ResultStore.Part(77, 3), back.result(), "where the result is, not the result");
        assertArrayEquals(state.encode(), read.encode());

        JobState failed = JobState.decode(
                read.failed("x".repeat(5000), new byte[] {1}, 70).encode());
        assertEquals(JobState.Status.FAILED, failed.status());
        assertEquals(4000, failed.error().length());
    }

    @Test
    void aStateKeepsItsSubmitterAndReadsWithoutIt() {
        TaskDone done = new TaskDone(MEMBER, 2, new long[] {10}, new ResultStore.Part(5, 1), null);
        JobState state = JobState.start("owner", "token", 100, 50)
                .withOwner("other", "token2", 200, 70)
                .withDone(Map.of(0, Map.of(1, done)), 80)
                .succeeded(90);

        JobState read = JobState.decode(state.encode());
        assertEquals("owner", read.submitter());
        assertEquals(50, read.submitted());
        assertEquals("other", read.owner());

        byte[] bytes = state.encode();
        int appended = 2 + "owner".length() + Long.BYTES;
        JobState older = JobState.decode(java.util.Arrays.copyOf(bytes, bytes.length - appended));
        assertEquals("other", older.submitter(), "a state without a submitter shows its owner");
        assertEquals(0, older.submitted());
        assertEquals(90, older.updated());

        JobState light = JobState.decode(read.withoutResults().encode());
        assertEquals(JobState.Status.SUCCEEDED, light.status());
        assertEquals(MEMBER, light.done(0).get(1).member());
        assertEquals(null, light.done(0).get(1).result());
        assertEquals(90, light.updated());
    }

    @Test
    void anAdaptedStageCountsItsUnitsAsTasks() {
        TaskDone done = new TaskDone(MEMBER, 2, new long[] {10}, null, null);
        JobState state = JobState.start("owner", "token", 100, 50)
                .withDone(Map.of(0, Map.of(0, done, 1, done), 1, Map.of(4, done)), 60)
                .withAdaptation(1, new Adaptation(new int[] {0, 1, 2}, new int[] {1, 4, 1}), 70);

        DatasetEngine.JobInfo info = DatasetService.info("job", JobState.decode(state.encode()), twoStages());

        DatasetEngine.StageInfo first = info.stages().get(0);
        DatasetEngine.StageInfo second = info.stages().get(1);
        assertEquals(List.of(2, 2, 2), List.of(first.partitions(), first.tasks(), first.done()));
        assertEquals(List.of(3, 6, 1), List.of(second.partitions(), second.tasks(), second.done()));
        assertEquals(Map.of(MEMBER, 1), second.doneBy());
        assertEquals("2 slices → shuffle 0 (hash, 3 partitions)", first.description());
        assertEquals("shuffle 0 → result", second.description());
        assertEquals("owner", info.submitter());
        assertEquals(50, info.submitted());
    }

    @Test
    void theShuffleStoreKeepsEachOutputUntilItsJobIsReleased() throws Exception {
        MemoryShuffleStore store = new MemoryShuffleStore();
        OutputId first = new OutputId("job", 0, 0, 1);
        ShuffleStore.Writer writer = store.writer(first, 2);
        writer.add(0, new byte[] {1}, new byte[] {10});
        writer.add(1, new byte[] {2}, new byte[] {20});
        writer.add(1, null, new byte[] {21});
        long[] sizes = writer.commit();

        assertEquals(2, sizes.length);
        assertTrue(sizes[1] > sizes[0]);
        Iterator<Record> records =
                store.records(ShuffleBlocks.sources(List.of(ShuffleBlocks.block(store, first, 1))), 16);
        List<String> read = new ArrayList<>();
        records.forEachRemaining(r -> read.add((r.key() == null ? "-" : "" + r.key()[0]) + "=" + r.value()[0]));
        assertEquals(List.of("2=20", "-=21"), read);

        ShuffleStore.Writer aborted = store.writer(new OutputId("job", 0, 1, 2), 2);
        aborted.add(0, new byte[] {3}, new byte[] {30});
        aborted.abort();
        assertEquals(null, ShuffleBlocks.block(store, new OutputId("job", 0, 1, 2), 0));
        assertEquals(
                null, ShuffleBlocks.block(store, new OutputId("job", 0, 0, 2), 0), "another attempt is another output");

        store.release("job");
        assertEquals(null, ShuffleBlocks.block(store, first, 0));
        assertTrue(store.jobs().isEmpty());
    }
}
