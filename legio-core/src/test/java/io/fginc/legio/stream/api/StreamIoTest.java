package io.fginc.legio.stream.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.StreamFixtures;
import io.fginc.legio.StreamFixtures.CollectSink;
import io.fginc.legio.TestMember;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.UnknownOutcomeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Stream jobs reading and writing topics and files, on three real nodes in this JVM. */
class StreamIoTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "stream-io-" + UUID.randomUUID();
    private final String sink = "sink-" + UUID.randomUUID();
    private LegioNode a;
    private LegioNode b;
    private LegioNode c;

    @TempDir
    Path dir;

    @BeforeEach
    void startCluster() {
        int[] ports = TestPorts.free(3);
        a = start(ports[0], ports);
        b = start(ports[1], ports);
        c = start(ports[2], ports);
        await(
                "3 members",
                () -> List.of(a, b, c).stream()
                        .allMatch(n -> n.isReady()
                                && n.members().size() == 3
                                && n.serviceDirectory().targets(Streams.SERVICE).size() == 3));
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> TestMember.node(l).crash());
        StreamFixtures.forget(sink);
    }

    @Test
    void aTopicIsStreamedToRollingFilesCommittedWhole() throws IOException {
        ReliableTopic<Integer> orders = a.memberTopic("orders", 10_000);
        StreamJob job = Streams.on(a)
                .from(TopicStreamSource.<Integer>of("orders", 10_000), WatermarkStrategy.none())
                .filter(n -> n % 3 == 0)
                .to(FileStreamSink.<Integer>of(dir.toString()))
                .start("to-files");
        IntStream.range(0, 300).forEach(orders::publish);
        await("100 lines committed", () -> lines(dir).size() >= 100);
        IntStream.range(300, 600).forEach(orders::publish);
        await("200 lines committed", () -> lines(dir).size() >= 200);

        List<Integer> written =
                lines(dir).stream().map(Integer::valueOf).sorted().toList();
        assertEquals(IntStream.range(0, 600).filter(n -> n % 3 == 0).boxed().toList(), written);
        assertTrue(visible(dir).size() >= 2, "a file per commit: " + visible(dir));
        job.cancel();
        assertEquals(StreamJob.Status.CANCELLED, job.awaitTermination(Duration.ofSeconds(10)));
    }

    @Test
    void aBoundedFileSourceFinishesTheJobAndFeedsATopic() throws IOException {
        for (int f = 0; f < 6; f++) {
            StringBuilder content = new StringBuilder();
            for (int i = 0; i < 50; i++) {
                content.append(f * 50 + i).append('\n');
            }
            Files.writeString(dir.resolve("part-" + f + ".txt"), content);
        }
        var subscription = c.<String>memberTopic("lines", 1_000).subscribe("check");
        StreamJob job = Streams.on(b)
                .from(FileStreamSource.of(dir.toString()).splits(3).once(), WatermarkStrategy.none())
                .map(line -> "n" + line)
                .to(TopicStreamSink.of("lines", 1_000))
                .start("from-files");

        assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(30)));
        Set<String> seen = new HashSet<>();
        List<String> all = new ArrayList<>();
        for (String m = subscription.poll(); m != null; m = subscription.poll()) {
            all.add(m);
            seen.add(m);
        }
        assertEquals(300, all.size(), "each line once");
        assertEquals(IntStream.range(0, 300).mapToObj(i -> "n" + i).collect(java.util.stream.Collectors.toSet()), seen);
    }

    @Test
    void aStreamReadsTheTopicAgainWhenTheMemberThatStartedItLeaves() {
        ReliableTopic<Integer> events = a.memberTopic("events", 10_000);
        IntStream.range(0, 200).forEach(events::publish);
        StreamJob job = Streams.on(b)
                .from(TopicStreamSource.<Integer>of("events", 10_000), WatermarkStrategy.none())
                .to(new CollectSink<>(sink))
                .start("survivor");
        await("read", () -> StreamFixtures.committed(sink).size() >= 200);

        TestMember.node(b).crash();
        for (int i = 200; i < 400; i++) {
            try {
                assertEquals(i, events.publish(i));
            } catch (UnknownOutcomeException lostReply) {
                // A crash can lose the append reply. This test is the sole publisher and the topic
                // retains every event. Wait for the surviving copies before deciding whether to retry.
                await(
                        "survivors ready",
                        () -> a.members().size() == 2
                                && c.members().size() == 2
                                && a.clusterInfo().join().redundancy() == Redundancy.SAFE);
                reconcileAppend(events, i);
            }
        }
        List<Integer> expected = IntStream.range(0, 400).boxed().toList();
        assertEquals(expected, events.read(0, 401).messages());

        // Without checkpoints, the restarted job reads the topic anew: every event at least once.
        await("every event", () -> new HashSet<>(StreamFixtures.committed(sink)).equals(new HashSet<>(expected)));
        Streams.on(a).job(job.id()).cancel();
        assertEquals(StreamJob.Status.CANCELLED, Streams.on(a).job(job.id()).awaitTermination(Duration.ofSeconds(10)));
    }

    @Test
    void aSolePublisherReconcilesBothPossibleOutcomesWithoutDuplicatingTheEvent() {
        ReliableTopic<Integer> events = a.memberTopic("reconcile", 10_000);
        events.publish(0);
        reconcileAppend(events, 0);
        reconcileAppend(events, 1);
        assertEquals(List.of(0, 1), events.read(0, 3).messages());
    }

    private static void reconcileAppend(ReliableTopic<Integer> events, int i) {
        ReliableTopic.Batch<Integer> batch = events.read(i, 1);
        if (batch.next() == i) {
            assertEquals(i, events.publish(i));
        } else {
            assertEquals(i + 1, batch.next());
            assertEquals(List.of(i), batch.messages());
        }
    }

    private static List<String> lines(Path directory) {
        List<String> lines = new ArrayList<>();
        try {
            for (Path file : visible(directory)) {
                lines.addAll(Files.readAllLines(file));
            }
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return lines;
    }

    private static List<Path> visible(Path directory) throws IOException {
        try (Stream<Path> listed = Files.list(directory)) {
            return listed.filter(p -> FileStreamSource.visible(p.getFileName().toString()))
                    .sorted()
                    .toList();
        }
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(Streams.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Timed out waiting for " + what);
    }
}
