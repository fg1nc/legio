import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.concurrent.TimeUnit;

/// D has Files but no SQL or Parquet jars. E has SQL and Parquet but no Files jar.
final class Peer {
    public static void main(String[] args) throws Exception {
        String id = args[2];
        var config = LegioConfig.builder().clusterName(args[0]).nodeId(id).bindAddress("127.0.0.1")
                .partitionCount(17).backupCount(1).multicast(false).persistIdentity(false).banner(false)
                .seeds(args[1]).liteMember(true).service(Datasets.SERVICE);
        if (id.equals("D")) config.service(new Capability("files", 1));
        try (var node = LegioNode.start(config.build())) {
            System.out.println("ready");
            if (System.in.read() != 1) throw new AssertionError("B disappeared");
            long start = System.nanoTime();
            while (!node.isReady() || node.serviceDirectory().targets(Datasets.SERVICE).stream()
                    .anyMatch(t -> t.uuid().equals("C"))) {
                if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(20)) {
                    throw new AssertionError(id + " still sees C");
                }
                Thread.sleep(25);
            }
            try {
                Datasets.on(node).requiring(new Capability("dataset.parquet", 1)).requiring(new Capability("files", 1))
                        .fromMap("prix").values().count();
                throw new AssertionError(id + " combined contracts from different processes");
            } catch (LegioException expected) {
                if (!expected.getMessage().contains("dataset.parquet@1")
                        || !expected.getMessage().contains("files@1")) throw expected;
            }
            var count = Datasets.on(node).fromMap("prix").values().countTracked();
            if (count.result().get(30, TimeUnit.SECONDS) != 1) {
                throw new AssertionError(id + " could not count after C left");
            }
            System.err.println(id + ": ordinary Dataset count OK without C");
        }
    }
}
