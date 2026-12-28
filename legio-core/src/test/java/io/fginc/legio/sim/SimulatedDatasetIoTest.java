package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.DatasetIoFixtures;
import io.fginc.legio.dataset.api.AdaptiveStats;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

/** External sources and sinks on simulated nodes while members crash, over many seeds ({@link Seeds}). */
class SimulatedDatasetIoTest {

    private static final AtomicInteger RETRIED = new AtomicInteger();

    /**
     * A member crashes just after committing a partition, at an instant drawn from the seed: when its
     * answer is lost, the partition is computed again elsewhere, but not written again. Every element
     * is committed exactly once, and the write counts each once.
     */
    @Test
    void aWriteCommitsEveryPartitionOnceWhileAMemberCrashes() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            String run = "sim-write-" + sim.seed();

            CompletableFuture<Long> written = a.datasets()
                    .range(0, 600, 6)
                    .map(n -> Row.of(List.of("n"), n))
                    .writeAsync(new DatasetIoFixtures.Memory(run));
            String onC = c.member().uuid();
            sim.await(
                    "c committed a partition",
                    () -> DatasetIoFixtures.committedBy(run).containsValue(onC) || written.isDone(),
                    Duration.ofMinutes(1));
            // Its answer may still be on the way, and is then lost: the partition is computed again.
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 3_000) * 1000L));
            sim.network().isolate(c.host());
            c.crash();

            assertEquals(600L, sim.result(written, Duration.ofMinutes(2)));
            Map<Integer, List<Row>> committed = DatasetIoFixtures.committed(run);
            assertEquals(6, committed.size(), "every partition committed");
            List<Long> numbers = new ArrayList<>();
            committed.values().forEach(rows -> rows.forEach(r -> numbers.add((Long) r.get("n"))));
            numbers.sort(null);
            assertEquals(LongStream.range(0, 600).boxed().toList(), numbers, "every element once");
            if (DatasetIoFixtures.attempts(run) > 6) {
                RETRIED.incrementAndGet();
            }
            DatasetIoFixtures.forget(run);
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || RETRIED.get() > 0,
                "a partition was written again after the crash for " + RETRIED.get() + " of " + seeds + " seeds");
    }

    /**
     * The splits name the members that read them best; one of them crashes during the job. Its
     * splits are read elsewhere, the others are placed on their member, and the filter pushed to the
     * source keeps the same rows.
     *
     * <p>The placement is what the preference promises: each split of the member still in the
     * cluster is first read there. A task there may still be late (its result waits on a copy held by
     * the member that crashed, until that member is known to be gone) and then be copied to another
     * member, as any late task is ({@link io.fginc.legio.dataset.api.AdaptiveExecution}): every read of such a split
     * elsewhere must be one of those copies.
     */
    @Test
    void theSplitsOfAMemberThatCrashedAreReadElsewhere() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            String run = "sim-read-" + sim.seed();
            String onB = b.member().uuid();
            AdaptiveStats before =
                    a.datasets().adaptiveStats().plus(b.datasets().adaptiveStats());

            CompletableFuture<List<Row>> rows = a.datasets()
                    .read(new DatasetIoFixtures.Numbers(
                            run, 6, 50, List.of(onB, c.member().uuid())))
                    .where(Filter.lt("n", 290))
                    .collectAsync();
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 10_000) * 1000L));
            c.crash();

            List<Row> result = sim.result(rows, Duration.ofMinutes(2));
            assertEquals(290, result.size());
            for (int i = 0; i < result.size(); i++) {
                assertEquals(i, result.get(i).get("n"), "in order, once");
            }
            long copies = a.datasets()
                    .adaptiveStats()
                    .plus(b.datasets().adaptiveStats())
                    .minus(before)
                    .speculativeTasks();
            Map<Integer, List<String>> readers = DatasetIoFixtures.readers(run);
            long readElsewhere = 0;
            for (int split = 0; split < 6; split += 2) {
                List<String> members = readers.getOrDefault(split, List.of());
                assertFalse(members.isEmpty(), "split " + split + " read");
                assertEquals(onB, members.getFirst(), "split " + split + " first read on the member it prefers");
                readElsewhere += members.stream().filter(m -> !m.equals(onB)).count();
            }
            assertTrue(
                    readElsewhere <= copies,
                    readElsewhere + " reads of b's splits elsewhere, for " + copies + " copies of late tasks");
            DatasetIoFixtures.forget(run);
        });
    }
}
