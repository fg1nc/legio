import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/// The storage JVM compiles with just the member and portable API on its module path.
final class StorageSmoke {
    public static void main(String[] args) throws Exception {
        for (String module :
                new String[] {"io.fginc.legio.cp", "io.fginc.legio.compute", "io.fginc.legio.dataset", "io.fginc.legio.dataset.client", "io.fginc.legio.coordination"
                }) {
            if (ModuleLayer.boot().findModule(module).isPresent()) throw new AssertionError(module);
        }
        if (ModuleLayer.boot().findModule("io.fginc.legio.raft").isPresent() != args[0].startsWith("recovery-"))
            throw new AssertionError("Unexpected Raft module composition");
        var builder = config(args[0]).nodeId(args[2]);
        if (!args[1].equals("-")) builder.seeds(args[1]);
        try (var storage = LegioNode.start(builder.build())) {
            if (storage.cp().enabled()) {
                var groups = storage.cp().groups().stream().map(io.fginc.legio.CpGroupInfo::name).sorted().toList();
                if (!groups.equals(java.util.List.of("legio.engines", "metadata")))
                    throw new AssertionError("Unexpected groups on bare voter " + groups);
                try {
                    storage.cp().lock("no-provider");
                    throw new AssertionError("Unexpected CP structures");
                } catch (io.fginc.legio.api.LegioException expected) {
                    if (!expected.getMessage().contains("legio-cp")) throw expected;
                }
            }
            if (args[2].equals("A")) storage.map("prices").put("apple", "3");
            else
                await(() -> storage.isReady()
                        && storage.members().size() == 2
                        && "3".equals(storage.map("prices").get("apple")));
            System.out.println("127.0.0.1:" + storage.localMember().port());
            System.out.flush();
            if (System.in.read() < 0) throw new AssertionError("Coordinator disappeared");
            if (!"3".equals(storage.map("prices").get("apple"))) throw new AssertionError("Lost map");
        }
    }

    private static LegioConfig.Builder config(String name) {
        var builder = LegioConfig.builder()
                .clusterName(name)
                .multicast(false)
                .persistIdentity(false)
                .partitionCount(17)
                .banner(false);
        return name.startsWith("recovery-") ? builder.cpVoters("A", "B", "D") : builder;
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long start = System.nanoTime();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(25)) throw new AssertionError("Cluster not ready");
            Thread.sleep(25);
        }
    }
}
