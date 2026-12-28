package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ReliableTopic;
import io.fginc.legio.StreamFixtures;
import io.fginc.legio.StreamFixtures.CollectSink;
import io.fginc.legio.TaskContext;
import io.fginc.legio.stream.api.FileStreamSink;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.TopicStreamSource;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Streams reading a Legio topic on simulated nodes while members crash, over many seeds ({@link Seeds}). */
class SimulatedStreamIoTest {

    /**
     * A stream reads a topic; a member crashes at an instant drawn from the seed, possibly the one
     * reading the topic or the one holding its entry, while more messages come. The job restarts
     * and, without checkpoints, reads the topic again from its oldest message: every message reaches
     * the sink at least once, none is lost.
     */
    @Test
    void aStreamReadingATopicLosesNoMessageWhenAMemberCrashes() {
        Seeds.check(Simulation.Builder::streamWorkers, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            String sink = "sim-topic-" + sim.seed();
            ReliableTopic<Integer> events = a.topic("events", 10_000);
            IntStream.range(0, 150).forEach(events::publish);

            a.streams()
                    .from(TopicStreamSource.<Integer>of("events", 10_000), WatermarkStrategy.none())
                    .map(n -> n * 2)
                    .to(new CollectSink<>(sink))
                    .start("sim-topic");
            sim.await("a first commit", () -> !StreamFixtures.committed(sink).isEmpty(), Duration.ofMinutes(1));
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 2_000) * 1_000_000L));
            List<SimNode> others = List.of(b, c);
            SimNode victim = others.get((int) Math.floorMod(sim.seed(), 2L));
            SimNode survivor = victim == b ? c : b;
            victim.crash();
            ReliableTopic<Integer> more = survivor.topic("events", 10_000);
            IntStream.range(150, 300).forEach(more::publish);

            Set<Integer> expected =
                    IntStream.range(0, 300).map(n -> n * 2).boxed().collect(Collectors.toSet());
            sim.await(
                    "every message at least once",
                    () -> new HashSet<>(StreamFixtures.committed(sink)).containsAll(expected),
                    Duration.ofMinutes(2));
            Set<Object> seen = new HashSet<>(StreamFixtures.committed(sink));
            assertEquals(expected, seen, "nothing else");
            StreamFixtures.forget(sink);
        });
    }

    private static final Map<String, String> MEMBERS = new ConcurrentHashMap<>();

    private static final UnaryOperator<io.fginc.legio.sim.Simulation.Builder> CHECKPOINTS = b -> b.streamWorkers()
            .nodes(c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(300))
                    .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofSeconds(5)));

    /**
     * A member dies right after its file sink prepared a checkpoint: once the job restarted and
     * committed later checkpoints, none of the files it had pending is left hidden (each is either
     * committed by the restored checkpoint or deleted as prepared for no kept one). Then the job is
     * cancelled: what it prepared for checkpoints not complete is deleted too.
     */
    @Test
    void aFileSinkLeavesNoPendingFileAfterARestartOrACancel() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            Path out = Files.createTempDirectory("legio-sim-files-");
            String run = "files-" + sim.seed();
            try {
                StreamJob started = a.streams()
                        .from(
                                new SimulatedStreamExactlyOnceTest.CountingSource(2, 1_000_000),
                                WatermarkStrategy.<Long>none())
                        .to(new Where<Long>(run, FileStreamSink.of(out.toString())))
                        .start(run, 2);
                sim.await("a file pending", () -> !pending(out).isEmpty(), Duration.ofMinutes(1));
                sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 50)));
                Set<String> pendingAtCrash = pending(out);
                if (pendingAtCrash.isEmpty()) {
                    sim.await("a file pending", () -> !pending(out).isEmpty(), Duration.ofMinutes(1));
                    pendingAtCrash = pending(out);
                }
                String name = pendingAtCrash.iterator().next();
                String subtask = targetOf(name).split("-")[1];
                String victim = MEMBERS.get(run + "/" + Integer.parseInt(subtask));
                SimNode dies = List.of(a, b, c).stream()
                        .filter(n -> n.member().uuid().equals(victim))
                        .findFirst()
                        .orElseThrow();
                long crashCheckpoint = pendingAtCrash.stream()
                        .mapToLong(SimulatedStreamIoTest::checkpointOf)
                        .max()
                        .orElseThrow();
                dies.crash();
                SimNode survivor = dies == a ? b : a;
                StreamJob job = survivor.streams().job(started.id());
                sim.await(
                        "two more checkpoints committed after the restart",
                        () -> visible(out).stream().anyMatch(f -> checkpointOf(f) > crashCheckpoint + 1),
                        Duration.ofMinutes(2));
                Set<String> left = new HashSet<>(pending(out));
                left.retainAll(pendingAtCrash);
                assertTrue(left.isEmpty(), "pending files prepared before the crash still there: " + left);

                job.cancel();
                sim.runFor(Duration.ofSeconds(5));
                assertEquals(Set.of(), pending(out), "pending files after the cancel");
            } finally {
                MEMBERS.keySet().removeIf(k -> k.startsWith(run + "/"));
                try (var files = Files.walk(out)) {
                    files.sorted(java.util.Comparator.reverseOrder())
                            .forEach(p -> p.toFile().delete());
                }
            }
        });
    }

    private static Set<String> pending(Path directory) {
        return names(directory).stream().filter(n -> n.endsWith(".pending")).collect(Collectors.toSet());
    }

    private static Set<String> visible(Path directory) {
        return names(directory).stream().filter(n -> !n.startsWith(".")).collect(Collectors.toSet());
    }

    private static Set<String> names(Path directory) {
        try (var files = Files.list(directory)) {
            return files.map(p -> p.getFileName().toString()).collect(Collectors.toSet());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Returns the visible {@code part-<subtask>-<checkpoint>-...} name for a pending or published file. */
    private static String targetOf(String name) {
        return name.startsWith(".4-") ? name.substring(3, name.length() - ".pending".length()) : name;
    }

    private static long checkpointOf(String name) {
        return Long.parseLong(targetOf(name).split("-")[2]);
    }

    /** Notes which member opened each subtask's writer, and writes with {@code sink}. */
    record Where<T>(String run, StreamSink<T> sink) implements StreamSink<T> {
        @Override
        public Writer<T> open(int subtask, int parallelism, TaskContext task) throws Exception {
            MEMBERS.put(run + "/" + subtask, task.member().uuid());
            return sink.open(subtask, parallelism, task);
        }
    }
}
