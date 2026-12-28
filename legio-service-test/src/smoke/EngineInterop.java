import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.stream.api.FileStreamSink;
import io.fginc.legio.stream.api.FileStreamSource;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/// A and B store the blocks. Only C has a file system and participates in the stream.
final class EngineInterop {
    private static LegioConfig.Builder member(String cluster, String id) {
        return LegioConfig.builder().nodeId(id).clusterName(cluster).bindAddress("127.0.0.1")
                .partitionCount(17).backupCount(1).multicast(false).persistIdentity(false).banner(false)
                .cpVoters("A", "B", "C");
    }

    public static void main(String[] args) throws Exception {
        String cluster = UUID.randomUUID().toString();
        try (var a = LegioNode.start(member(cluster, "A").build())) {
            String address = "127.0.0.1:" + a.localMember().port();
            try (var b = LegioNode.start(member(cluster, "B").seeds(address).build());
                 var c = LegioNode.start(member(cluster, "C").seeds(address).liteMember(true)
                         .service(LegioFiles.SERVICE).service(Streams.SERVICE)
                         .option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(500)).build())) {
                long start = System.nanoTime();
                while (!b.isReady() || !c.isReady() || c.members().size() != 3 || c.cp().groups().stream()
                        .noneMatch(g -> g.name().equals("legio.engines") && g.leader() != null)) {
                    if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(30)) {
                        throw new AssertionError("Cluster or engine registry unavailable");
                    }
                    Thread.sleep(25);
                }
                copy(c);
            }
        }
    }

    private static void copy(LegioNode worker) throws Exception {
        var docs = LegioFiles.on(worker, "docs");
        docs.createDirectories("input");
        Files.writeString(docs.path("input/items.txt"), "apple\npear\n");
        var job = Streams.on(worker)
                .from(FileStreamSource.of("legio:/docs/input").splits(1).once(), WatermarkStrategy.none())
                .to(FileStreamSink.<String>of("legio:/docs/output"))
                .start("copy");
        if (job.awaitTermination(Duration.ofSeconds(45)) != StreamJob.Status.FINISHED) {
            throw new AssertionError(job.status() + " " + job.error());
        }
        var values = new ArrayList<String>();
        try (var parts = Files.list(Path.of(URI.create("legio:/docs/output")))) {
            for (var part : parts.toList()) {
                if (!part.getFileName().toString().startsWith(".")) values.addAll(Files.readAllLines(part));
            }
        }
        if (!values.stream().sorted().toList().equals(List.of("apple", "pear"))) {
            throw new AssertionError("Unexpected committed output: " + values);
        }
    }
}
