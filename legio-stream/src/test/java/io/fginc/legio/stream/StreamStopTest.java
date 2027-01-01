package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.stream.api.FileStreamSink;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamSource;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(90)
class StreamStopTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final ConcurrentHashMap<String, Gate> GATES = new ConcurrentHashMap<>();

    private enum Stop {
        CANCEL,
        RENAME_FAILURE,
        SWEEP
    }

    @Test
    void cancelPublishesTheCheckpointBeforeItsNotificationIsProcessed(@TempDir Path directory) throws Exception {
        stop(directory, Stop.CANCEL);
    }

    @Test
    void aFailedFinalRenameLeavesThePreparedFileIntact(@TempDir Path directory) throws Exception {
        stop(directory, Stop.RENAME_FAILURE);
    }

    @Test
    void aSweepBeforeTheStopMessagePublishesTheCompleteCheckpoint(@TempDir Path directory) throws Exception {
        stop(directory, Stop.SWEEP);
    }

    private void stop(Path directory, Stop stop) throws Exception {
        int port = TestPorts.free(1)[0];
        String id = UUID.randomUUID().toString();
        Gate gate = new Gate();
        GATES.put(id, gate);
        try (var node = LegioNode.start(LegioConfig.builder()
                .clusterName(id)
                .service(Streams.SERVICE)
                .option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(200))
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
            StreamService service = MemberContext.of(node).engine(StreamService.class);
            StreamJob job = Streams.on(node)
                    .from(new Source(id), WatermarkStrategy.none())
                    .to(FileStreamSink.of(directory.toString()))
                    .start("orders", 1);
            Path pending;
            Path target;
            try {
                assertTrue(gate.prepared.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS), job::error);
                try (var paths = Files.list(directory)) {
                    pending = paths.filter(p -> p.toString().endsWith(".pending"))
                            .findFirst()
                            .orElseThrow();
                }
                String name = pending.getFileName().toString();
                target = directory.resolve(name.substring(".4-".length(), name.length() - ".pending".length()));
                long checkpoint = Long.parseLong(target.getFileName().toString().split("-")[2]);
                assertTrue(job.awaitCheckpoint(checkpoint, TIMEOUT), job::error);
                if (stop != Stop.SWEEP) {
                    if (stop == Stop.RENAME_FAILURE) Files.createDirectory(target);
                    job.cancel();
                } else {
                    // Record the cancellation and run the local sweep's stop before delivery of Stop.
                    byte[] before;
                    StreamJobState cancelled;
                    do {
                        before = service.readState(job.id());
                        cancelled = StreamJobState.decode(before)
                                .withStatus(
                                        StreamJobState.Status.CANCELLED,
                                        null,
                                        service.clock().millis());
                    } while (!service.replaceState(job.id(), before, cancelled.encode()));
                    service.stopLocal(job.id(), Long.MAX_VALUE);
                }
            } finally {
                gate.release.countDown();
            }
            await(() -> service.stats().subtasks() == 0);
            if (stop == Stop.RENAME_FAILURE) {
                assertTrue(Files.isRegularFile(pending), "pending file lost after failed commit");
                assertEquals("order\n", Files.readString(pending));
            } else {
                assertTrue(Files.isRegularFile(target), "complete checkpoint was not published");
                assertEquals("order\n", Files.readString(target));
                assertFalse(Files.exists(pending));
            }
        } finally {
            GATES.remove(id);
        }
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Timed out waiting for stream progress");
            Thread.sleep(10);
        }
    }

    private static final class Gate {
        final CountDownLatch prepared = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
    }

    private record Part(String id) implements StreamSource.Split {}

    /** Hold the subtask between acknowledgement and processing its completion notification. */
    private record Source(String id) implements StreamSource<String, Part> {
        public List<Part> splits(TaskContext task) {
            return List.of(new Part(id));
        }

        public Reader<String> open(Part part, byte[] position, TaskContext task) {
            Gate gate = GATES.get(id);
            return new Reader<>() {
                boolean emitted;
                boolean prepared;

                public boolean poll(Duration wait, Emitter<String> out) throws InterruptedException {
                    if (!emitted) {
                        out.emit("order");
                        emitted = true;
                    } else if (prepared) {
                        gate.prepared.countDown();
                        gate.release.await();
                    }
                    return true;
                }

                public byte[] position() {
                    prepared = emitted;
                    return null;
                }
            };
        }
    }
}
