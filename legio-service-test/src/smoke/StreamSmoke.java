import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.stream.api.FileStreamSource;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.TopicStreamSink;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.spi.FileSystemProvider;
import java.time.Duration;
import java.util.UUID;

/// The Stream client is the root. JPMS discovers the worker without Files or Dataset.
final class StreamSmoke {
    public static void main(String[] args) throws Exception {
        var selected = new io.fginc.legio.spi.ServiceDirectory.Capability("stream", 1);
        var other = new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1);
        var boot = ModuleLayer.boot();
        if (boot.findModule("io.fginc.legio." + args[0]).isEmpty()
                || boot.findModule("io.fginc.legio.collections").isEmpty()
                || boot.findModule("io.fginc.legio.files").isPresent()
                || boot.findModule("io.fginc.legio.dataset").isPresent()
                || boot.findModule("io.fginc.legio.dataset.client").isPresent()) {
            throw new AssertionError("Unexpected module graph for " + args[0] + ": " + boot);
        }
        var nio = FileSystemProvider.installedProviders().stream()
                .filter(p -> p.getScheme().equals("legio"))
                .map(p -> p.getClass().getModule().getName())
                .toList();
        if (!nio.equals(java.util.List.of())) {
            throw new AssertionError("Unexpected legio: providers " + nio);
        }

        try (var storage = LegioNode.start(config().build())) {
            storage.map("prices").put("apple", "3");
            try (var worker = LegioNode.start(config().service(selected).build())) {
                var services = worker.serviceDirectory();
                if (services.targets(selected).size() != 1
                        || !services.targets(other).isEmpty()
                        || !services.targets(ClusterExecutor.SERVICE).isEmpty()
                        || !services.targets(new io.fginc.legio.spi.ServiceDirectory.Capability("dataset", 1))
                                .isEmpty()
                        || !storage.serviceDirectory().targets(selected).isEmpty()) {
                    throw new AssertionError("Unexpected service activation");
                }
                runStream(worker);
            }
            if (!"3".equals(storage.map("prices").get("apple"))) throw new AssertionError("Lost map");
        }
    }

    private static LegioConfig.Builder config() {
        return LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .multicast(false)
                .persistIdentity(false)
                .partitionCount(17)
                .banner(false);
    }

    private static void runStream(LegioNode worker) throws Exception {
        Path input = Files.createTempDirectory("legio-stream");
        Path part = input.resolve("part.txt");
        try {
            Files.writeString(part, "apple\n");
            var lines = worker.<String>memberTopic("items", 100).subscribe("check");
            var job = Streams.on(worker)
                    .from(FileStreamSource.of(input.toString()).splits(1).once(), WatermarkStrategy.none())
                    .to(TopicStreamSink.of("items", 100))
                    .start("items");
            if (job.awaitTermination(Duration.ofSeconds(30)) != StreamJob.Status.FINISHED) {
                throw new AssertionError("Stream failed: " + job.error());
            }
            if (!"apple".equals(lines.poll()) || lines.poll() != null) throw new AssertionError("Unexpected output");
        } finally {
            Files.deleteIfExists(part);
            Files.deleteIfExists(input);
        }
    }
}
