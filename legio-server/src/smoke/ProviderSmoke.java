import io.fginc.legio.operations.ServiceLines;
import io.fginc.legio.spi.NearCacheProvider;
import io.fginc.legio.spi.PeerDirectoryProvider;
import io.fginc.legio.spi.PemProvider;
import io.fginc.legio.spi.ValueCipherProvider;
import java.util.ServiceLoader;

/** Start with the member and portable contracts as roots, so JPMS must discover the providers in the distribution. */
final class ProviderSmoke {
    private record Identify() implements io.fginc.legio.Mandatum<io.fginc.legio.Member> {
        @Override
        public io.fginc.legio.Member call(io.fginc.legio.TaskContext context) {
            return context.member();
        }
    }

    public static void main(String[] args) throws Exception {
        try (var member = io.fginc.legio.LegioNode.start(io.fginc.legio.LegioConfig.builder()
                .clusterName(java.util.UUID.randomUUID().toString()).multicast(false).persistIdentity(false)
                .bindAddress("127.0.0.1").publicAddress("127.0.0.1").partitionCount(7)
                .javaSerializationAllow(Identify.class.getName())
                .service(io.fginc.legio.ClusterExecutor.SERVICE).build())) {
            if (!member.applications().deploy("v1", java.util.Map.of("demo.App", new byte[]{1}))
                    || member.compute().applications().size() != 1)
                throw new AssertionError("Application registry unavailable");
            var queue = member.<String>memberQueue("jobs", 1);
            if (!queue.offer("one") || queue.offer("two") || !"one".equals(queue.poll())
                    || member.counter("seen").incrementAndGet() != 1)
                throw new AssertionError("Distributed structures unavailable");
            member.map("cities").put("fr", "Paris");
            var count = new io.fginc.legio.api.Compute.Query("cities", "this = 'Paris'", java.util.List.of(),
                    io.fginc.legio.api.Compute.Aggregate.COUNT, null, null);
            if (!"1".equals(member.compute().query(count, null, 1).rows().getFirst().values().getFirst().value()))
                throw new AssertionError("Owner-side aggregate unavailable");
            var plan = new io.fginc.legio.api.Compute.Query("cities", "this = 'Paris'", java.util.List.of("__key"), null, null, null);
            var rows = member.compute().query(plan, null, 1).rows();
            if (rows.size() != 1 || !"fr".equals(rows.getFirst().values().getFirst().value()))
                throw new AssertionError("Portable query failed");
            if (!member.jobs().submit("example", new Identify()))
                throw new AssertionError("Job registry unavailable");
            long deadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
            while (!member.jobs().status("example").state().terminal() && System.nanoTime() < deadline)
                Thread.sleep(20);
            var status = member.jobs().status("example");
            if (status.state() != io.fginc.legio.ClusterJobs.State.SUCCEEDED
                    || !member.localMember().equals(member.jobs().result("example")))
                throw new AssertionError("Job execution failed: " + status);
        }

        var engines = ServiceLoader.load(io.fginc.legio.spi.MemberService.class).stream()
                .map(p -> p.type().getModule().getName())
                .collect(java.util.stream.Collectors.toSet());
        var required = java.util.Set.of("io.fginc.legio.compute", "io.fginc.legio.dataset", "io.fginc.legio.stream", "io.fginc.legio.files");
        if (!engines.containsAll(required)) throw new AssertionError("Missing engines in " + engines);
        require(ServiceLoader.load(io.fginc.legio.engine.Consensus.Provider.class).findFirst().orElseThrow(), "io.fginc.legio.raft");
        require(ServiceLoader.load(io.fginc.legio.MemberConsensus.class).findFirst().orElseThrow(), "io.fginc.legio.cp");
        require(ServiceLoader.load(io.fginc.legio.engine.MapArchive.class).findFirst().orElseThrow(), "io.fginc.legio.backup");
        require(io.fginc.legio.ClusterInfo.Renderer.find().orElseThrow(), "io.fginc.legio.reports");
        require(io.fginc.legio.spi.ValueRenderer.require(), "io.fginc.legio.reports");
        require(ServiceLoader.load(io.fginc.legio.JvmInfo.Sampler.class).findFirst().orElseThrow(), "io.fginc.legio.metrics");
        require(io.fginc.legio.spi.KeyProvider.builder(), "io.fginc.legio.crypto");
        require(ValueCipherProvider.load(), "io.fginc.legio.crypto");
        require(io.fginc.legio.spi.PersistenceProvider.load(), "io.fginc.legio.persistence");
        require(NearCacheProvider.load(), "io.fginc.legio.nearcache");
        require(ServiceLoader.load(PeerDirectoryProvider.class).findFirst().orElseThrow(), "io.fginc.legio.trust");
        require(ServiceLoader.load(PemProvider.class).findFirst().orElseThrow(), "io.fginc.legio.pem");
        if (!"\"ok\"".equals(ServiceLines.quote("ok"))) throw new AssertionError("Missing rendering provider");
    }

    private static void require(Object provider, String expected) {
        Module module = provider.getClass().getModule();
        if (!expected.equals(module.getName())) {
            throw new AssertionError("Expected " + expected + ", got " + module);
        }
    }
}
