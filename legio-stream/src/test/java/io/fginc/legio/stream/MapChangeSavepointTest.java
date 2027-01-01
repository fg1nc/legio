package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.MapChangeSource;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.TopicStreamSink;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class MapChangeSavepointTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Test
    void aJobAndItsSavepointStartAgainFromAnImageAfterTheLossOfTheLogs() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var node = LegioNode.start(LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .service(Streams.SERVICE)
                .option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(500))
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + port)
                .partitionCount(3)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build())) {
            await(() -> node.isReady()
                    && !node.serviceDirectory().targets(Streams.SERVICE).isEmpty());
            var source = new MapChangeSource<Integer, Integer>("orders", 64);
            var data = node.<Integer, Integer>memberMap("orders");
            int p = data.partitionOf(1);
            var plan = Streams.on(node)
                    .from(source, WatermarkStrategy.none())
                    .filter(change -> change.partition() == p)
                    .map(change -> change.kind() + "=" + change.value())
                    .to(TopicStreamSink.<String>of("out", 64));
            try (var capture = source.capture(node)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                data.put(1, 1);
                data.put(1, 2);
                var job = plan.start("view");
                awaitTail(node, job, List.of("BEGIN=null", "READY=null", "UPSERT=1", "UPSERT=2"));
                assertTrue(job.awaitCheckpoint(1, TIMEOUT), job::error);
                long first = job.savepoint("v1").checkpoint();
                assertTrue(job.awaitCheckpoint(first + 1, TIMEOUT), job::error);
                var saved = job.savepoint("v1");

                // The running job. The new logs grow past its positions, one change after the other.
                loseLogs(node);
                data.put(1, 3);
                awaitTail(node, job, List.of("RESET=null", "UPSERT=3", "READY=null"));
                for (int i = 4; i < 9; i++) data.put(1, i);
                awaitTail(node, job, List.of("UPSERT=7", "UPSERT=8"));
                job.cancel();
                assertEquals(StreamJob.Status.CANCELLED, job.awaitTermination(TIMEOUT));

                // The savepoint made on the lost logs.
                var resumed = plan.startFrom("again", 1, "v1", saved);
                awaitTail(
                        node,
                        resumed,
                        List.of(
                                "RESET=null",
                                "UPSERT=3",
                                "READY=null",
                                "UPSERT=4",
                                "UPSERT=5",
                                "UPSERT=6",
                                "UPSERT=7",
                                "UPSERT=8"));
                resumed.cancel();
                assertEquals(StreamJob.Status.CANCELLED, resumed.awaitTermination(TIMEOUT));
            }
        }
    }

    private static void loseLogs(LegioNode node) {
        MemberContext.of(node)
                .maps(new Capability("collections", 1))
                .dataMap("topics")
                .clear();
    }

    private static void awaitTail(LegioNode node, StreamJob job, List<String> tail) throws InterruptedException {
        var out = node.<String>memberTopic("out", 64);
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (true) {
            var all = out.read(0, 64).messages();
            if (all.size() >= tail.size()
                    && all.subList(all.size() - tail.size(), all.size()).equals(tail)) return;
            if (System.nanoTime() >= deadline) fail("Expected " + tail + " at the end of " + all + ", " + job.error());
            Thread.sleep(25);
        }
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Condition timed out");
            Thread.sleep(25);
        }
    }
}
