import io.fginc.legio.*;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.client.DatasetClient;
import io.fginc.legio.stream.api.FileStreamSource;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.TopicStreamSink;
import io.fginc.legio.stream.api.WatermarkStrategy;
import io.fginc.legio.stream.client.StreamClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/// Two JVMs. Only the worker can load the engines or the legio: file system.
final class SubmissionSmoke {
    private static LegioConfig.Builder member(String cluster, String id) {
        return LegioConfig.builder().nodeId(id).clusterName(cluster).bindAddress("127.0.0.1")
                .partitionCount(7).backupCount(0).multicast(false).persistIdentity(false).banner(false);
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 3) {
            try (var worker = LegioNode.start(member(args[0], "worker").seeds(args[1]).liteMember(true)
                    .service(Datasets.SERVICE).service(Streams.SERVICE).service(new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1)).build())) {
                Files.createDirectories(Path.of(java.net.URI.create("legio:/docs/incoming")));
                Files.writeString(Path.of(java.net.URI.create("legio:/docs/incoming/prices.txt")), "apple\npear\n");
                System.out.println("ready");
                if (System.in.read() < 0) throw new AssertionError("Caller disappeared");
            }
            return;
        }
        var modules = ModuleLayer.boot().modules().stream().map(Module::getName)
                .filter(name -> name.startsWith("io.fginc.legio")).collect(Collectors.toSet());
        if (!modules.equals(Set.of("io.fginc.legio.api", "io.fginc.legio", "io.fginc.legio.collections", "io.fginc.legio.dataset.client", "io.fginc.legio.stream.client")))
            throw new AssertionError("Unexpected caller modules " + modules);
        String cluster = UUID.randomUUID().toString();
        try (var caller = LegioNode.start(member(cluster,"caller").build())) {
            caller.map("prices").put("apple","3");
            var child = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                    "--module-path",args[0],"--add-modules","ALL-MODULE-PATH",args[1],cluster,
                    "127.0.0.1:" + caller.localMember().port(),"worker").redirectError(ProcessBuilder.Redirect.INHERIT).start();
            try {
                var ready = java.util.concurrent.CompletableFuture.supplyAsync(() -> {
                    try { return child.inputReader().readLine(); }
                    catch (java.io.IOException error) { throw new java.io.UncheckedIOException(error); }
                });
                if (!"ready".equals(ready.get(30,TimeUnit.SECONDS))) throw new AssertionError("Worker unavailable");
                var directory = caller.serviceDirectory();
                long start = System.nanoTime();
                while (directory.targets(Datasets.SERVICE).size()!=1
                        || directory.targets(Streams.SERVICE,Set.of(new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1))).size()!=1) {
                    if (System.nanoTime()-start > TimeUnit.SECONDS.toNanos(20)) throw new AssertionError("Missing worker");
                    Thread.sleep(25);
                }
                var datasets = DatasetClient.connect(caller);
                var count = datasets.fromMap("prices").values().countTracked();
                if (count.result().get(30,TimeUnit.SECONDS)!=1L) throw new AssertionError("Wrong remote count");
                var job = datasets.job(count.id()).orElseThrow();
                if (!"worker".equals(job.coordinator()) || job.status()!=DatasetJob.Status.SUCCEEDED
                        || datasets.jobs().stream().noneMatch(j -> j.id().equals(job.id())))
                    throw new AssertionError("Wrong coordinator " + job);
                if (!datasets.range(1,5,2).collect().equals(List.of(1L,2L,3L,4L)))
                    throw new AssertionError("Remote partitions lost");
                var messages = caller.<String>memberTopic("items",16).subscribe("reader");
                var streams = StreamClient.connect(caller);
                var transfer = streams.from(FileStreamSource.of("legio:/docs/incoming").once(),WatermarkStrategy.none())
                        .to(TopicStreamSink.of("items",16)).start("lines");
                if (transfer.awaitTermination(Duration.ofSeconds(30))!=StreamJob.Status.FINISHED
                        || streams.job(transfer.id())==null || !streams.jobs().contains(transfer)
                        || !"apple".equals(messages.poll()) || !"pear".equals(messages.poll()))
                    throw new AssertionError("Remote stream failed: " + transfer.error());
                System.out.println("Remote Dataset and Streaming OK, caller modules " + modules);
                child.getOutputStream().write(1);
                child.getOutputStream().flush();
                if (!child.waitFor(30,TimeUnit.SECONDS) || child.exitValue()!=0) throw new AssertionError("Worker exit");
            } finally {
                if (child.isAlive()) child.destroyForcibly().waitFor();
            }
        }
    }
}
