package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.StreamFixtures;
import io.fginc.legio.StreamFixtures.CollectSink;
import io.fginc.legio.StreamFixtures.ListSource;
import io.fginc.legio.stream.api.StreamAggregator;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.WatermarkStrategy;
import io.fginc.legio.stream.api.WindowResult;
import io.fginc.legio.stream.api.Windows;
import io.fginc.legio.stream.client.StreamClient;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Stream jobs on simulated nodes while members crash, over many seeds ({@link Seeds}). The cluster
 * takes no checkpoints: a restarted job reads its sources anew, so its sink sees every result at
 * least once, and each result it sees is right.
 */
class SimulatedStreamTest {

    private static final int SPLITS = 3;
    private static final int PER_SPLIT = 400;
    private static final int KEYS = 5;
    private static final AtomicInteger CRASHED_MID_RUN = new AtomicInteger();

    @Test
    void forgottenJobIsNotCancelled() {
        Seeds.runOne(1, Simulation.Builder::streamWorkers, sim -> {
            SimNode worker = sim.start();
            SimNode observer = sim.start();
            sim.awaitStreamWorkers(2, worker, observer);
            String sink = "sim-forgotten";
            var job = worker.streams()
                    .from(ListSource.numbers(1, 1, 1, 1, false), WatermarkStrategy.<Long>none())
                    .to(new CollectSink<>(sink))
                    .start("finite");
            var client = StreamClient.connect(observer.memberApi());
            var remote = client.job(job.id());
            assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(30)));
            assertEquals(StreamJob.Status.FINISHED, remote.status());

            sim.runFor(Duration.ofMinutes(6));
            assertNull(worker.streams().job(job.id()));
            assertNull(client.job(job.id()));
            assertEquals(StreamJob.Status.UNKNOWN, job.status());
            assertEquals(StreamJob.Status.UNKNOWN, remote.awaitTermination(Duration.ofSeconds(30)));
            assertNull(remote.error());
            StreamFixtures.forget(sink);
        });
    }

    /**
     * A member running subtasks crashes at an instant drawn from the seed: the coordinator deploys
     * the job again on the members left, and every window gets its exact count.
     */
    @Test
    void aWindowedJobGivesEveryCountWhileAMemberCrashes() {
        Seeds.check(Simulation.Builder::streamWorkers, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            String sink = "sim-windows-" + sim.seed();

            StreamJob job = windowedCounts(a, sink);
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 1_500)));
            if (job.status() != StreamJob.Status.FINISHED) {
                CRASHED_MID_RUN.incrementAndGet();
            }
            c.crash();

            sim.await("finished", () -> job.status() == StreamJob.Status.FINISHED, Duration.ofMinutes(3));
            assertResults(sink);
            StreamFixtures.forget(sink);
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || CRASHED_MID_RUN.get() >= seeds / 2,
                "the crash fell during the run for " + CRASHED_MID_RUN.get() + " of " + seeds + " seeds");
    }

    /**
     * The member that started the job, and coordinates it, crashes while it runs: another member
     * takes the job over from its recorded state, deploys it again, and the job finishes.
     */
    @Test
    void anotherMemberCoordinatesAJobWhoseCoordinatorCrashed() {
        Seeds.check(Simulation.Builder::streamWorkers, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            String sink = "sim-takeover-" + sim.seed();

            StreamJob started = windowedCounts(a, sink);
            sim.runFor(Duration.ofMillis(200 + Math.floorMod(sim.seed() * 7919, 800)));
            a.crash();

            sim.await(
                    "finished elsewhere",
                    () -> {
                        StreamJob seen = b.streams().job(started.id());
                        return seen != null && seen.status() == StreamJob.Status.FINISHED;
                    },
                    Duration.ofMinutes(3));
            assertResults(sink);
            StreamFixtures.forget(sink);
        });
    }

    /** A job that ends while nothing fails writes each result exactly once. */
    @Test
    void withoutFailuresEachResultIsWrittenOnce() {
        Seeds.check(Simulation.Builder::streamWorkers, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitStreamWorkers(2, a, b);
            String sink = "sim-once-" + sim.seed();

            StreamJob job = windowedCounts(b, sink);
            sim.await("finished", () -> job.status() == StreamJob.Status.FINISHED, Duration.ofMinutes(2));
            assertResults(sink);
            assertEquals(expected().size(), StreamFixtures.committed(sink).size(), "no duplicate");
            StreamFixtures.forget(sink);
        });
    }

    private static StreamJob windowedCounts(SimNode node, String sink) {
        return node.streams()
                .from(
                        ListSource.numbers(SPLITS, PER_SPLIT, 10, 8, false).paced(1),
                        WatermarkStrategy.<Long>eventTime(Duration.ofMillis(50)))
                .keyBy(n -> n % KEYS)
                .window(Windows.tumbling(Duration.ofSeconds(1)))
                .aggregate(StreamAggregator.count())
                .to(new CollectSink<>(sink))
                .start("windowed-counts");
    }

    /** Every window's count, each right: duplicates of a right result are allowed. */
    private static void assertResults(String sink) {
        Set<String> seen = new HashSet<>();
        for (Object o : StreamFixtures.committed(sink)) {
            WindowResult<?, ?> r = (WindowResult<?, ?>) o;
            seen.add(r.key() + "@" + r.start() + "=" + r.value());
        }
        assertEquals(expected(), seen);
    }

    private static Set<String> expected() {
        Map<String, Long> counts = new HashMap<>();
        for (int s = 0; s < SPLITS; s++) {
            for (int k = 0; k < PER_SPLIT; k++) {
                long n = (long) s * PER_SPLIT + k;
                long start = (k * 10L) / 1000 * 1000;
                counts.merge((n % KEYS) + "@" + start, 1L, Long::sum);
            }
        }
        Set<String> expected = new HashSet<>();
        counts.forEach((k, v) -> expected.add(k + "=" + v));
        assertTrue(expected.size() == KEYS * 4);
        return expected;
    }
}
