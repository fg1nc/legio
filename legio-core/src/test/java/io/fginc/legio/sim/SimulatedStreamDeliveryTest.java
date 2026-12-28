package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.StreamFixtures;
import io.fginc.legio.StreamFixtures.CollectSink;
import io.fginc.legio.StreamFixtures.ListSource;
import io.fginc.legio.stream.api.StreamAggregator;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.WatermarkStrategy;
import io.fginc.legio.stream.api.WindowResult;
import io.fginc.legio.stream.api.Windows;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

/**
 * What a stream job does when its messages between two live members are lost, or cannot be sent:
 * it goes on and finishes, or it fails and says why. It never stays {@code RUNNING} for ever.
 */
class SimulatedStreamDeliveryTest {

    private static final int SPLITS = 3;
    private static final int PER_SPLIT = 400;
    private static final int KEYS = 5;

    /**
     * A member is cut off for 300 ms, far below the failure detection: the batches, credits and
     * reports sent meanwhile are lost, and sent again once the link is back.
     */
    @Test
    void aJobFinishesAfterItsMessagesWereLostForAMoment() {
        LongStream.rangeClosed(1, 2)
                .forEach(seed -> Seeds.runOne(seed, Simulation.Builder::streamWorkers, sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    SimNode c = sim.start();
                    sim.awaitStreamWorkers(3, a, b, c);
                    String sink = "delivery-cut-" + seed;
                    StreamJob job = windowedCounts(a, sink);
                    sim.runFor(Duration.ofMillis(150));
                    sim.network().isolate(c.host());
                    sim.runFor(Duration.ofMillis(300));
                    sim.network().heal();

                    sim.await("finished", () -> job.status() == StreamJob.Status.FINISHED, Duration.ofSeconds(90));
                    assertEquals(expected(), results(sink));
                    StreamFixtures.forget(sink);
                }));
    }

    /**
     * An element larger than {@code maxMessageBytes} cannot go to the member of the next subtask:
     * the job fails, and its error names the limit.
     */
    @Test
    void anElementTooLargeToSendFailsTheJob() {
        Seeds.runOne(1, b -> b.streamWorkers().nodes(c -> c.maxMessageBytes(16 << 20)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitStreamWorkers(2, a, b);
            String sink = "delivery-large";
            int large = 17 << 20;
            StreamJob job = a.streams()
                    // Every element goes to one subtask: those of the other member's source cross the network.
                    .from(ListSource.numbers(2, 2, 10, 1, false), WatermarkStrategy.<Long>eventTime(Duration.ZERO))
                    .map(n -> "x".repeat(large))
                    .keyBy(s -> s.length())
                    .window(Windows.tumbling(Duration.ofSeconds(1)))
                    .aggregate(StreamAggregator.count())
                    .to(new CollectSink<>(sink))
                    .start("large", 2);

            sim.await("failed", () -> job.status() == StreamJob.Status.FAILED, Duration.ofMinutes(2));
            assertNotNull(job.error());
            assertTrue(job.error().contains("maxMessageBytes"), job.error());
            StreamFixtures.forget(sink);
        });
    }

    /**
     * Checkpoints are set per member, and one member keeps the default (none): the job runs as the
     * member that submitted it says, wherever its subtasks are, and finishes.
     */
    @Test
    void aJobFinishesWhenTheMembersDisagreeOnCheckpoints() {
        for (String without : new String[] {"node-1", "node-3"}) {
            Seeds.runOne(
                    1,
                    b -> b.streamWorkers()
                            .nodes(c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(300))
                                    .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofSeconds(5)))
                            .node(without, c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ZERO)),
                    sim -> {
                        SimNode a = sim.start();
                        SimNode b = sim.start();
                        SimNode c = sim.start();
                        sim.awaitStreamWorkers(3, a, b, c);
                        String sink = "delivery-mixed-" + without;
                        StreamJob job = windowedCounts(a, sink);
                        sim.await("finished", () -> job.status() == StreamJob.Status.FINISHED, Duration.ofSeconds(60));
                        assertEquals(expected(), results(sink), "member without checkpoints: " + without);
                        StreamFixtures.forget(sink);
                    });
        }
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
                .start("delivery");
    }

    private static Set<String> results(String sink) {
        Set<String> seen = new HashSet<>();
        for (Object o : StreamFixtures.committed(sink)) {
            WindowResult<?, ?> r = (WindowResult<?, ?>) o;
            seen.add(r.key() + "@" + r.start() + "=" + r.value());
        }
        return seen;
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
        return expected;
    }
}
