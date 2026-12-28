package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Partitioning;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A reduce partition several times larger than the heap is read a range at a time: the shuffle
 * ends, in a JVM of its own whose heap is a fraction of the partition.
 */
class ShuffleReadMemoryTest {

    /** The heap of the JVM that runs the shuffle. */
    private static final String HEAP = "-Xmx128m";

    /** Records of 1 KiB, all in one reduce partition: about 300 MiB. */
    private static final long RECORDS = 300_000;

    @TempDir
    Path dir;

    @Test
    void aReducePartitionLargerThanTheHeapIsReadWithoutRunningOutOfMemory() throws Exception {
        List<String> command = new ArrayList<>();
        command.add(ProcessHandle.current()
                .info()
                .command()
                .orElse(Path.of(System.getProperty("java.home"), "bin", "java").toString()));
        command.addAll(List.of(
                HEAP,
                "-XX:+ExitOnOutOfMemoryError",
                "-cp",
                System.getProperty("java.class.path"),
                Shuffle.class.getName(),
                dir.toString(),
                Long.toString(RECORDS)));
        Path log = dir.resolve("shuffle.log");
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        if (!process.waitFor(5, TimeUnit.MINUTES)) {
            process.destroyForcibly();
            throw new AssertionError("The shuffle did not end in 5 minutes: " + tail(log));
        }
        String output = tail(log);
        assertEquals(0, process.exitValue(), "the JVM of the shuffle failed: " + output);
        assertTrue(output.contains("records=" + RECORDS), output);
    }

    private static String tail(Path log) throws IOException {
        // The child JVM can mix native launcher diagnostics with UTF-8 output on Windows.
        // Keep the ASCII record count readable even when a diagnostic has a different encoding.
        String text = new String(Files.readAllBytes(log), StandardCharsets.UTF_8);
        return text.length() > 4_000 ? text.substring(text.length() - 4_000) : text;
    }

    /**
     * Two nodes in this JVM shuffle {@code args[1]} records of 1 KiB into one reduce partition and
     * count them; spill files under {@code args[0]}. Prints {@code records=<count>}.
     */
    public static final class Shuffle {

        private Shuffle() {}

        public static void main(String[] args) throws Exception {
            Path spill = Path.of(args[0]);
            long records = Long.parseLong(args[1]);
            String cluster = "shuffle-memory-" + UUID.randomUUID();
            int[] ports = TestPorts.free(2);
            List<LegioNode> nodes = new ArrayList<>();
            try {
                for (int port : ports) {
                    nodes.add(start(cluster, port, ports, spill));
                }
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                while (!nodes.stream().allMatch(n -> n.isReady() && n.members().size() == 2)) {
                    if (System.nanoTime() > deadline) {
                        throw new AssertionError("no cluster of 2");
                    }
                    Thread.sleep(20);
                }
                long count = io.fginc.legio.dataset.api.Datasets.on(nodes.getFirst())
                        .range(0, records, 8)
                        .toKeyed(n -> n, n -> new byte[1024])
                        .partitionBy(Partitioning.hash(1))
                        .count();
                System.out.println("records=" + count);
            } finally {
                nodes.forEach(LegioNode::shutdown);
            }
            System.exit(0);
        }

        private static LegioNode start(String cluster, int port, int[] seeds, Path spill) {
            LegioConfig.Builder builder = LegioConfig.builder()
                    .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                    .clusterName(cluster)
                    .bindAddress("127.0.0.1")
                    .persistIdentity(false)
                    .publicAddress("127.0.0.1")
                    .port(port)
                    .portAutoIncrement(false)
                    .multicast(false)
                    .banner(false)
                    .taskConcurrency(2)
                    .option(DatasetOptions.SHUFFLE_MEMORY, 4L << 20)
                    .option(DatasetOptions.SHUFFLE_DIR, spill);
            for (int seed : seeds) {
                builder.seeds("127.0.0.1:" + seed);
            }
            return LegioNode.start(builder.build());
        }
    }
}
