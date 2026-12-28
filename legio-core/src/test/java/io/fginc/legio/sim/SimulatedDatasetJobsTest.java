package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.DatasetJob;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** The jobs the cluster shows ({@code Datasets.jobs()}) on simulated nodes, over many seeds ({@link Seeds}). */
class SimulatedDatasetJobsTest {

    /** Elements mapped so far, per seed: a task ran, so the job was recorded. */
    private static final Map<Long, AtomicInteger> MAPPED = new ConcurrentHashMap<>();

    private static final AtomicInteger TAKEN_OVER = new AtomicInteger();

    @Test
    void publicationAndCancellationHaveOneWinnerAcrossMembers() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            var access = new DatasetJob.Access(
                    Duration.ofMinutes(2),
                    Set.of(c.member().uuid()),
                    Set.of(b.member().uuid()));
            var job = a.datasets().publishing(access).range(0, 100, 8).countTracked();
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 300)));
            boolean cancelled = b.datasets().cancelJob(job.id());
            sim.await("publication decided", job.result()::isDone, Duration.ofMinutes(1));
            assertEquals(cancelled, job.result().isCancelled());
            var expected = cancelled ? DatasetJob.OutcomeStatus.CANCELLED : DatasetJob.OutcomeStatus.SUCCEEDED;
            for (var member : List.of(a, b, c)) {
                var outcome = member.datasets().outcome(job.id()).orElseThrow();
                assertEquals(expected, outcome.status());
                assertEquals(cancelled ? null : Long.valueOf(100), outcome.result());
            }
        });
    }

    /**
     * The member that submitted a job crashes while it runs: the job stays listed under its
     * submitter, with the member that took it over as coordinator, and every stage complete.
     */
    @Test
    void aJobTakenOverStaysListedUnderItsSubmitter() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            long seed = sim.seed();
            MAPPED.put(seed, new AtomicInteger());

            a.datasets()
                    .fromCollection(IntStream.range(0, 600).boxed().toList(), 5)
                    .map(i -> {
                        MAPPED.get(seed).incrementAndGet();
                        return i;
                    })
                    .toKeyed(i -> i % 7, i -> i)
                    .reduceByKey(Integer::sum)
                    .saveToMapAsync("totals");
            sim.await("a task ran", () -> MAPPED.get(seed).get() > 0, Duration.ofMinutes(1));
            sim.runFor(Duration.ofNanos(Math.floorMod(seed * 7919, 5_000) * 1000L));
            a.crash();

            List<DatasetJob> jobs = List.of();
            for (int i = 0; i < 240; i++) {
                sim.runFor(Duration.ofMillis(500));
                jobs = b.datasets().jobs();
                if (jobs.size() == 1 && jobs.getFirst().status() != DatasetJob.Status.RUNNING) {
                    break;
                }
            }
            MAPPED.remove(seed);
            assertEquals(1, jobs.size(), jobs.toString());
            DatasetJob job = jobs.getFirst();
            assertEquals(DatasetJob.Status.SUCCEEDED, job.status(), job.toString());
            assertEquals(a.member().uuid(), job.submitter());
            if (!job.coordinator().equals(a.member().uuid())) {
                TAKEN_OVER.incrementAndGet();
                assertTrue(List.of(b.member().uuid(), c.member().uuid()).contains(job.coordinator()), job.toString());
            }
            for (DatasetJob.Stage stage : job.stages()) {
                assertTrue(stage.complete(), job.toString());
            }
            Map<Integer, Integer> expected = new HashMap<>();
            IntStream.range(0, 600).forEach(i -> expected.merge(i % 7, i, Integer::sum));
            assertEquals(expected, new HashMap<>(c.<Integer, Integer>map("totals")));
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || TAKEN_OVER.get() >= seeds / 2,
                "taken over for " + TAKEN_OVER.get() + " of " + seeds + " seeds");
    }
}
