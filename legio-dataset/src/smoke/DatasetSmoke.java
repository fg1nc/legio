import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/// Separate sources for coordinator and storage. Only the JVM running C and D has the executor and
/// coordination jars.
final class DatasetSmoke {
    public static void main(String[] args) throws Exception {
        simple(args);
        recovery(args);
    }

    private static void simple(String[] args) throws Exception {
        String cluster = UUID.randomUUID().toString();
        try (var a = new Storage(args,cluster,"-","A");
             var b = new Storage(args,cluster,a.address,"B");
             var c = LegioNode.start(config(cluster).seeds(a.address,b.address)
                     .liteMember(true).service(Datasets.SERVICE).build())) {
            await(() -> c.isReady() && c.members().size()==3);
            var prices = Datasets.on(c).fromMap("prices");
            if (prices.count() != 1L || !Datasets.on(c).jobs().isEmpty()) throw new AssertionError("Direct count");
            if (prices.values().count()!=1L) throw new AssertionError("Dataset plan");
        }
    }

    private static void recovery(String[] args) throws Exception {
        String cluster = "recovery-" + UUID.randomUUID();
        try (var a = new Storage(args,cluster,"-","A");
             var b = new Storage(args,cluster,a.address,"B");
             var d = LegioNode.start(config(cluster).nodeId("D").seeds(a.address,b.address)
                     .liteMember(true).service(Datasets.SERVICE).build())) {
            await(() -> d.cp().groups().stream().anyMatch(g -> g.name().equals("legio.engines") && g.leader() != null));
            try (var c = LegioNode.start(config(cluster).nodeId("C").seeds(a.address,b.address)
                        .liteMember(true).service(Datasets.SERVICE).build())) {
                await(() -> c.isReady() && c.members().size()==4);
                var accepted = Datasets.on(c).fromMap("prices").countRecoverable("first");
                if (!accepted.id().equals("resume.first")) throw new AssertionError("Wrong job ID");
            }
            var replay = Datasets.on(d).fromMap("prices").countRecoverable("first");
            if (replay.result().get(45, TimeUnit.SECONDS) != 1L) throw new AssertionError("Recovery");
            if (!Datasets.on(d).job(replay.id()).orElseThrow().submitter().equals("C"))
                throw new AssertionError("Duplicate submission");
        }
    }

    private static LegioConfig.Builder config(String name) {
        var builder = LegioConfig.builder().clusterName(name).multicast(false).persistIdentity(false)
                .partitionCount(17).banner(false);
        return name.startsWith("recovery-") ? builder.cpVoters("A", "B", "D") : builder;
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long start=System.nanoTime();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime()-start>TimeUnit.SECONDS.toNanos(25)) throw new AssertionError("Cluster not ready");
            Thread.sleep(25);
        }
    }

    private static final class Storage implements AutoCloseable {
        private final Process process;
        final String address;

        Storage(String[] args, String cluster, String seed, String name) throws Exception {
            String java = Path.of(System.getProperty("java.home"),"bin","java").toString();
            process = new ProcessBuilder(java,"--module-path",cluster.startsWith("recovery-") ? args[2] : args[0],"--add-modules","io.fginc.legio",
                    args[1],cluster,seed,name).redirectError(ProcessBuilder.Redirect.INHERIT).start();
            try {
                var in=process.inputReader();
                long start=System.nanoTime();
                while (process.isAlive() && !in.ready()) {
                    if(System.nanoTime()-start>TimeUnit.SECONDS.toNanos(40)) throw new AssertionError("Storage timed out");
                    Thread.sleep(25);
                }
                address=in.readLine();
                if (address==null || !address.startsWith("127.0.0.1:")) throw new AssertionError("Storage did not start");
            } catch(Throwable failure) {
                process.destroyForcibly().waitFor();
                throw failure;
            }
        }

        public void close() throws Exception {
            try {
                process.getOutputStream().write(1);
                process.getOutputStream().flush();
                if (!process.waitFor(30,TimeUnit.SECONDS) || process.exitValue()!=0)
                    throw new AssertionError("Storage failed");
            } finally {
                if (process.isAlive()) process.destroyForcibly().waitFor();
            }
        }
    }
}
