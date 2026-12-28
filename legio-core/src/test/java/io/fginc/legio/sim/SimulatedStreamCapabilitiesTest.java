package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.StreamFixtures;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.FileStreamSink;
import io.fginc.legio.stream.api.FileStreamSource;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamSource;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.WatermarkStrategy;
import io.fginc.legio.stream.api.Windows;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SimulatedStreamCapabilitiesTest {
    private static final Duration WAIT = Duration.ofMinutes(1);
    private static final Set<Capability> FILES = Set.of(LegioFiles.SERVICE);

    @Test
    void checksEveryConnectorOnTheSameWorkerBeforeListingSplits() {
        Seeds.check(
                builder -> builder.mapsOnly()
                        .nodes(c -> c.partitionCount(7))
                        .node("node-1", c -> c.service(Streams.SERVICE))
                        .node("node-2", c -> c.service(LegioFiles.SERVICE))
                        .node(
                                "node-3",
                                c -> c.service(Streams.SERVICE)
                                        .service(LegioFiles.SERVICE)
                                        .liteMember(true)),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    sim.awaitMembers(2, a, b);
                    var directory = a.node().services();
                    sim.await(
                            "files advertised separately",
                            () -> directory.targets(LegioFiles.SERVICE).size() == 1,
                            WAIT);
                    var streams = a.streams();
                    var output = FileStreamSink.<String>of("legio:/docs/out");
                    var failure = assertThrows(
                            LegioException.class,
                            () -> streams.from(new Unopened(0), WatermarkStrategy.none())
                                    .to(output)
                                    .start("no-common-worker"));
                    assertTrue(failure.getMessage().contains("files@1"), failure::getMessage);
                    assertTrue(streams.jobs().isEmpty());

                    var lateFailure = assertThrows(
                            LegioException.class,
                            () -> streams.from(new Unopened(0), WatermarkStrategy.none())
                                    .keyBy(value -> value)
                                    .window(Windows.tumbling(Duration.ofSeconds(1)))
                                    .lateTo(output)
                                    .reduce(String::concat)
                                    .to(new StreamFixtures.CollectSink<>("on-time"))
                                    .start("late-items"));
                    assertTrue(lateFailure.getMessage().contains("files@1"), lateFailure::getMessage);
                    assertTrue(streams.jobs().isEmpty());

                    var c = sim.start();
                    sim.awaitMembers(3, a, b, c);
                    sim.await(
                            "stream with files",
                            () -> directory.targets(Streams.SERVICE, FILES).size() == 1,
                            WAIT);
                    var wrongVersion = new Unopened(2);
                    failure = assertThrows(
                            LegioException.class,
                            () -> streams.from(wrongVersion, WatermarkStrategy.none())
                                    .to(output)
                                    .start("wrong-version"));
                    assertTrue(failure.getMessage().contains("files@2"), failure::getMessage);
                    assertTrue(streams.jobs().isEmpty());

                    var docs = b.files("docs");
                    docs.createDirectories("input");
                    Files.writeString(docs.path("input/items.txt"), "apple\npear\n");
                    String sink = "files-" + sim.seed();
                    try {
                        var job = streams.from(
                                        FileStreamSource.of("legio:/docs/input").splits(3), WatermarkStrategy.none())
                                .to(new StreamFixtures.CollectSink<>(sink))
                                .start("items", 3);
                        sim.await(
                                "all readers placed",
                                () -> c.streams().localStats().subtasks() == 3,
                                WAIT);
                        assertEquals(0, streams.localStats().subtasks());
                        sim.await(
                                "items delivered",
                                () -> StreamFixtures.committed(sink).size() == 2,
                                WAIT);
                        assertEquals(List.of("apple", "pear"), StreamFixtures.committed(sink));
                        job.cancel();
                    } finally {
                        StreamFixtures.forget(sink);
                    }
                });
    }

    /** The AP scanner A cannot load this plan. Only C can take it over from B. */
    @Test
    void delegatesRecoveryToAnEligibleWorker() {
        Seeds.check(
                builder -> builder.streamWorkers()
                        .nodes(c -> c.partitionCount(7))
                        .node("node-1", c -> c.nodeId("A"))
                        .node("node-2", c -> c.nodeId("B").service(LegioFiles.SERVICE))
                        .node("node-3", c -> c.nodeId("C").service(LegioFiles.SERVICE)),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    var c = sim.start();
                    sim.awaitStreamWorkers(3, a, b, c);
                    sim.await(
                            "two eligible workers",
                            () -> List.of(a, b, c).stream()
                                    .allMatch(n -> n.node()
                                                    .services()
                                                    .targets(Streams.SERVICE, FILES)
                                                    .size()
                                            == 2),
                            WAIT);
                    b.files("docs").createDirectories("input");
                    String sink = "recovered-files-" + sim.seed();
                    try {
                        var job = b.streams()
                                .from(FileStreamSource.of("legio:/docs/input").splits(2), WatermarkStrategy.none())
                                .to(new StreamFixtures.CollectSink<>(sink))
                                .start("input", 2);
                        sim.await(
                                "running on B and C",
                                () -> job.status() == StreamJob.Status.RUNNING
                                        && c.streams().localStats().subtasks() == 1
                                        && b.streams().localStats().subtasks() == 1,
                                WAIT);
                        b.crash();
                        sim.awaitMembers(2, a, c);
                        sim.await(
                                "redeployed on C",
                                () -> c.streams().localStats().subtasks() == 2,
                                WAIT);
                        assertEquals(0, a.streams().localStats().subtasks());
                        Files.writeString(c.files("docs").path("input/items.txt"), "apple\n");
                        sim.await(
                                "reading on C",
                                () -> StreamFixtures.committed(sink).contains("apple"),
                                WAIT);
                    } finally {
                        StreamFixtures.forget(sink);
                    }
                });
    }

    private record Unopened(int version) implements StreamSource<String, StreamSource.Split> {
        @Override
        public Set<Capability> requirements() {
            return version == 0 ? Set.of() : Set.of(new Capability("files", version));
        }

        @Override
        public List<Split> splits(TaskContext task) {
            throw new IllegalStateException("Source enumerated before placement");
        }

        @Override
        public Reader<String> open(Split split, byte[] position, TaskContext task) {
            throw new AssertionError("Unexpected reader");
        }
    }
}
