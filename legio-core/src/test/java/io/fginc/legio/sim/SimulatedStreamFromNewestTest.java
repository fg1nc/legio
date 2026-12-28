package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ReliableTopic;
import io.fginc.legio.StreamFixtures;
import io.fginc.legio.TaskContext;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.TopicStreamSource;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * {@link TopicStreamSource#fromNewest()} starts where the topic stood when the job started: a
 * restart before the first checkpoint reads on from there and skips nothing published since.
 */
class SimulatedStreamFromNewestTest {

    static final Map<Long, String> MEMBER = new ConcurrentHashMap<>();

    @Test
    void fromNewestRestartedBeforeTheFirstCheckpointLosesNothing() {
        Seeds.check(
                b -> b.streamWorkers()
                        .nodes(c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofSeconds(20))
                                .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofSeconds(5))),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    SimNode c = sim.start();
                    sim.awaitStreamWorkers(3, a, b, c);
                    String sink = "newest-" + sim.seed();
                    ReliableTopic<Integer> events = a.topic("events", 10_000);
                    IntStream.range(0, 50).forEach(events::publish); // before the job: skipped
                    a.streams()
                            .from(
                                    TopicStreamSource.<Integer>of("events", 10_000)
                                            .fromNewest(),
                                    WatermarkStrategy.none())
                            .to(new Where(sim.seed()))
                            .to(new StreamFixtures.CollectSink<>(sink))
                            .start("newest");
                    sim.await("the reader opened", () -> MEMBER.containsKey(sim.seed()), Duration.ofMinutes(1));
                    sim.runFor(Duration.ofSeconds(1));
                    IntStream.range(50, 100).forEach(events::publish); // read by the first generation
                    sim.runFor(Duration.ofSeconds(1));
                    String victim = MEMBER.get(sim.seed());
                    SimNode dies = List.of(a, b, c).stream()
                            .filter(n -> n.member().uuid().equals(victim))
                            .findFirst()
                            .orElseThrow();
                    SimNode survivor = dies == a ? b : a;
                    dies.crash();
                    sim.runFor(Duration.ofSeconds(5));
                    ReliableTopic<Integer> more = survivor.topic("events", 10_000);
                    IntStream.range(100, 150).forEach(more::publish);
                    sim.runFor(Duration.ofSeconds(60));
                    Set<Object> seen = new HashSet<>(StreamFixtures.committed(sink));
                    TreeSet<Integer> lost = new TreeSet<>();
                    for (int i = 50; i < 150; i++) {
                        if (!seen.contains(i)) lost.add(i);
                    }
                    StreamFixtures.forget(sink);
                    MEMBER.remove(sim.seed());
                    assertTrue(
                            lost.isEmpty(),
                            lost.size() + " messages lost: "
                                    + (lost.isEmpty() ? "" : lost.first() + ".." + lost.last()));
                });
    }

    record Where(long seed) implements StreamSink<Integer> {
        @Override
        public Writer<Integer> open(int subtask, int parallelism, TaskContext task) {
            MEMBER.put(seed, task.member().uuid());
            return new Writer<>() {
                @Override
                public void write(Integer e) {}

                @Override
                public byte[] prepare(long checkpoint) {
                    return new byte[0];
                }

                @Override
                public void commit(long checkpoint, byte[] prepared) {}
            };
        }
    }
}
