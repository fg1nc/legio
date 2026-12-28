package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.*;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.client.DatasetClient;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.stream.api.FileStreamSource;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.TopicStreamSink;
import io.fginc.legio.stream.api.WatermarkStrategy;
import io.fginc.legio.stream.client.StreamClient;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SimulatedSubmissionTest {
    private static final Duration WAIT = Duration.ofSeconds(30);

    @Test
    void datasetWithoutALocalEngine() {
        Seeds.check(
                builder -> builder.mapsOnly()
                        .nodes(c -> c.partitionCount(7))
                        .node("node-2", c -> c.liteMember(true).service(Datasets.SERVICE)),
                sim -> {
                    var a = sim.start();
                    var remote = DatasetClient.connect(a.memberApi());
                    assertThrows(LegioException.class, () -> a.datasets());
                    assertThrows(
                            LegioException.class, () -> remote.range(0, 8, 2).count());
                    var b = sim.start();
                    sim.awaitMembers(2, a, b);
                    sim.await(
                            "advertised Dataset",
                            () -> !a.node().services().targets(Datasets.SERVICE).isEmpty(),
                            WAIT);
                    a.map("prices").put("apple", "3");
                    assertEquals(1L, remote.fromMap("prices").count());
                    assertTrue(remote.jobs().isEmpty());
                    assertTrue(remote.job("missing").isEmpty());
                    var data = remote.range(0, 8, 2).filter(n -> n % 2 == 0);
                    var job = data.collectTracked();
                    assertEquals(List.of(0L, 2L, 4L, 6L), sim.result(job.result(), WAIT));
                    assertEquals(b.datasets().job(job.id()), remote.job(job.id()));
                    assertEquals(b.datasets().jobDiagnostics(job.id()), remote.jobDiagnostics(job.id()));
                    assertEquals(12L, data.reduce(Long::sum).orElseThrow());
                    assertTrue(data.anyMatch(n -> n == 4));
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> data.map(n -> {
                                        throw new IllegalArgumentException("bad row");
                                    })
                                    .count());
                    assertThrows(
                            LegioException.class,
                            () -> remote.requiring(LegioFiles.SERVICE)
                                    .range(0, 8, 2)
                                    .count());
                    assertThrows(LegioException.class, () -> a.datasets());
                    b.crash();
                    sim.awaitMembers(1, a);
                    assertThrows(LegioException.class, remote::jobs);
                    assertEquals("3", a.map("prices").get("apple"));
                });
    }

    @Test
    void streamPlacementCheckpointAndCancellation() {
        Seeds.check(
                builder -> builder.mapsOnly()
                        .nodes(c ->
                                c.partitionCount(7).option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(500)))
                        .node("node-2", c -> c.liteMember(true).service(Streams.SERVICE))
                        .node(
                                "node-3",
                                c -> c.liteMember(true).service(Streams.SERVICE).service(LegioFiles.SERVICE)),
                sim -> {
                    var a = sim.start();
                    var streams = StreamClient.connect(a.memberApi());
                    assertThrows(LegioException.class, () -> a.streams());
                    assertThrows(LegioException.class, streams::jobs);
                    var b = sim.start();
                    sim.awaitMembers(2, a, b);
                    var services = a.node().services();
                    sim.await(
                            "advertised Streaming",
                            () -> !services.targets(Streams.SERVICE).isEmpty(),
                            WAIT);
                    var plan = streams.from(FileStreamSource.of("legio:/docs/in"), WatermarkStrategy.none())
                            .to(TopicStreamSink.of("output", 10));
                    var missing = assertThrows(LegioException.class, () -> plan.start("missing-files"));
                    assertTrue(missing.getMessage().contains("files@1"));
                    assertTrue(streams.jobs().isEmpty());
                    var c = sim.start();
                    sim.awaitMembers(3, a, b, c);
                    sim.await(
                            "Files worker",
                            () -> services.targets(Streams.SERVICE, Set.of(LegioFiles.SERVICE))
                                            .size()
                                    == 1,
                            WAIT);
                    c.files("docs").createDirectories("in");
                    var job = plan.start("watch");
                    assertTrue(job.awaitCheckpoint(1, WAIT));
                    assertTrue(c.streams().localStats().subtasks() > 0);
                    assertEquals(0, b.streams().localStats().subtasks());
                    assertEquals(job, streams.job(job.id()));
                    assertNull(job.error());
                    long before = a.node().clock().nanos();
                    assertFalse(job.awaitCheckpoint(Long.MAX_VALUE, Duration.ofMillis(20)));
                    assertTrue(a.node().clock().nanos() - before
                            <= Duration.ofMillis(20).toNanos());
                    streams.job(job.id()).cancel();
                    assertEquals(StreamJob.Status.CANCELLED, job.awaitTermination(WAIT));
                    assertNull(streams.job("missing"));
                    assertThrows(LegioException.class, () -> a.streams());
                });
    }
}
