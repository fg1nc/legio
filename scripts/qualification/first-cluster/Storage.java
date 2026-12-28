import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.engine.BinaryMaps;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.nio.file.Path;
import java.nio.file.spi.FileSystemProvider;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

/** B starts the other members in separate processes. Both storage members have just the two Legio modules. */
final class Storage {
    // Observe announcements without linking any of the advertised services.
    private static final Capability DATASET = new Capability("dataset", 1);
    private static final Capability FILES = new Capability("files", 1);
    private static final Capability IMAGES = new Capability("images", 1);
    private static final String BLOCKS = BinaryMaps.namespace(IMAGES) + "/icons/" + BinaryMaps.BLOCKS;

    public static void main(String[] args) throws Exception {
        var modules = ModuleLayer.boot().modules().stream().map(Module::getName)
                .filter(name -> name.startsWith("io.fginc.legio")).sorted().toList();
        check(modules.equals(List.of("io.fginc.legio", "io.fginc.legio.api")), "Unexpected modules " + modules);
        if (FileSystemProvider.installedProviders().stream().anyMatch(p -> p.getScheme().equals("legio"))) {
            throw new AssertionError("Unexpected legio: provider on storage");
        }
        if (args.length == 1) {
            startA(args[0]);
            return;
        }

        String cluster = UUID.randomUUID().toString();
        Path sources = Path.of(args[0]);
        try (var a = new Child("A", "--module-path", System.getProperty("jdk.module.path"),
                     "--add-modules", "io.fginc.legio", sources.resolve("Storage.java").toString(), cluster);
             var b = LegioNode.start(config(cluster, "B").seeds(a.ready()).build())) {
            await(() -> replicated(b));
            await(() -> b.info().members().stream().filter(m -> m.member().equals(b.localMember()))
                    .anyMatch(m -> m.storage().orElseThrow().blocks() == 1));
            System.out.println("B: rebuilt the block on storage without Files");
            var prices = b.map("prix", Consistency.ALL);
            check("3".equals(prices.get("pomme")), "B did not receive pomme");
            System.out.println("B: prix[pomme]=3, two copies SAFE");

            String seed = "127.0.0.1:" + b.localMember().port();
            if (args.length >= 4) {
                try (var d = new Child("D", "-cp", args[2], sources.resolve("Peer.java").toString(), cluster, seed, "D");
                     var e = new Child("E", "-cp", args[3], sources.resolve("Peer.java").toString(), cluster, seed, "E")) {
                    check(d.ready().equals("ready") && e.ready().equals("ready"), "Missing peer");
                    await(() -> splitCapabilities(b));
                    runWorker(b, args[1], sources, cluster, seed, 5, args.length == 5 ? args[4] : null);
                    await(() -> splitCapabilities(b));
                    d.stop();
                    e.stop();
                }
            } else {
                runWorker(b, args[1], sources, cluster, seed, 3, null);
            }
            await(() -> replicated(b) && executors(b).isEmpty());
            prices.put("poire", "4");
            check("3".equals(prices.get("pomme")), "B lost pomme");
            System.out.println("B: no executor, wrote prix[poire]=4");
            a.stop();
            await(() -> b.isReady() && b.members().size() == 1 && b.info().redundancy() == Redundancy.AT_RISK);
            check("3".equals(b.map("prix").get("pomme")) && "4".equals(b.map("prix").get("poire")),
                    "B lost data after A left");
            check(java.util.Arrays.equals(new byte[]{2, 3},
                    MemberContext.of(b).binaryMaps(IMAGES).get(Consistency.AVAILABLE, BLOCKS, new byte[]{1})),
                    "B lost the block after A left");
            System.out.println("B: A left, AT_RISK, read pomme=3 and poire=4");
        }
    }

    private static boolean splitCapabilities(LegioNode b) {
        var directory = b.serviceDirectory();
        var parquet = new Capability("dataset.parquet", 1);
        return b.members().size() == 4 && Set.copyOf(executors(b)).equals(Set.of("D", "E"))
                && directory.targets(DATASET, Set.of(parquet)).stream().map(ServiceDirectory.Target::uuid)
                        .toList().equals(List.of("E"))
                && directory.targets(DATASET, Set.of(FILES)).stream().map(ServiceDirectory.Target::uuid)
                        .toList().equals(List.of("D"))
                && directory.targets(DATASET, Set.of(parquet, FILES)).isEmpty();
    }

    private static void runWorker(LegioNode b, String path, Path sources, String cluster, String seed, int count, String planner)
            throws Exception {
        try (var c = new Child("C", "-cp", path, sources.resolve("Worker.java").toString(),
                cluster, seed, Integer.toString(count))) {
            check(c.ready().equals("done"), "Worker did not finish");
            await(() -> b.members().size() == count && executors(b).size() == count - 2
                    && executors(b).contains("C"));
            System.out.println("B: Dataset executors " + executors(b));
            if (planner != null) {
                try (var f = new Child("F", "-cp", planner, sources.resolve("Planner.java").toString(), cluster, seed)) {
                    check(f.ready().equals("done"), "Remote SQL failed");
                    await(() -> b.members().size() == count + 1);
                    check(!executors(b).contains("F"), "F advertised a Dataset engine");
                    f.stop();
                }
            }
            c.stop();
        }
    }

    private static void startA(String cluster) throws Exception {
        try (var a = LegioNode.start(config(cluster, "A").build())) {
            MemberContext.of(a).binaryMaps(IMAGES).set(Consistency.AVAILABLE, BLOCKS, new byte[]{1}, new byte[]{2, 3});
            a.map("prix").put("pomme", "3");
            check("3".equals(a.map("prix").get("pomme")), "First read failed");
            System.err.println("A: wrote prix[pomme]=3");
            System.out.println("127.0.0.1:" + a.localMember().port());
            check(System.in.read() == 1, "B disappeared");
            await(() -> replicated(a) && executors(a).isEmpty());
            check("4".equals(a.map("prix", Consistency.ALL).get("poire")), "A did not receive poire");
            System.err.println("A: no executor, read prix[poire]=4");
        }
    }

    private static LegioConfig.Builder config(String cluster, String id) {
        return LegioConfig.builder().clusterName(cluster).nodeId(id).bindAddress("127.0.0.1")
                .partitionCount(17).backupCount(1).multicast(false).persistIdentity(false).banner(false);
    }

    private static boolean replicated(LegioNode node) {
        return node.isReady() && node.members().size() == 2 && node.info().redundancy() == Redundancy.SAFE;
    }

    private static List<String> executors(LegioNode node) {
        return node.serviceDirectory().targets(DATASET).stream().map(ServiceDirectory.Target::uuid).toList();
    }

    private static void await(Callable<Boolean> condition) throws Exception {
        long start = System.nanoTime();
        while (!condition.call()) {
            check(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(60), "Cluster did not converge");
            Thread.sleep(25);
        }
    }

    private static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }

    /** stdout signals readiness, stdin releases the member, stderr carries its diagnostics. */
    private static final class Child implements AutoCloseable {
        private final Process process;

        Child(String id, String... args) throws Exception {
            var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-Xlog:class+load=info:file=" + id + ".classes.log::filecount=0");
            builder.command().addAll(List.of(args));
            process = builder.redirectError(ProcessBuilder.Redirect.INHERIT).start();
        }

        String ready() throws Exception {
            var reader = process.inputReader();
            await(() -> !process.isAlive() || reader.ready());
            String line = reader.readLine();
            check(line != null && process.isAlive(), "Member failed before readiness");
            return line;
        }

        void stop() throws Exception {
            process.getOutputStream().write(1);
            process.getOutputStream().flush();
            check(process.waitFor(30, TimeUnit.SECONDS) && process.exitValue() == 0, "Member failed to stop");
        }

        public void close() throws Exception {
            if (process.isAlive()) process.destroyForcibly().waitFor();
        }
    }
}
