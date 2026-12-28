import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** The serving JVM has the provider. The calling JVM has only the two production jars. */
final class ServiceSmoke {
    private static final Capability ECHO = new Capability("test.echo", 1);

    public static void main(String[] args) throws Exception {
        boolean serving = args.length == 2;
        if (ModuleLayer.boot().findModule("io.fginc.legio.echo").isPresent() != serving) {
            throw new AssertionError("Unexpected provider on the module path");
        }
        String cluster = serving ? UUID.randomUUID().toString() : args[0];
        var config = LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        if (!serving) {
            try (var client = LegioNode.start(config.liteMember(true).seeds(args[1]).build())) {
                var directory = client.serviceDirectory();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (directory.targets(ECHO).isEmpty()) {
                    if (System.nanoTime() >= deadline) throw new AssertionError("Echo not advertised");
                    Thread.sleep(20);
                }
                var reader = new Capability("test.echo.reader", 2);
                var target = directory.targets(ECHO, Set.of(reader)).getFirst();
                if (!directory.targets(reader).isEmpty()
                        || !directory.targets(ECHO, Set.of(new Capability(reader.name(), 1))).isEmpty()) {
                    throw new AssertionError("A connector must match exactly and cannot accept requests");
                }
                if (!target.uuid().equals(args[2])) throw new AssertionError("Unexpected target");
                byte[] data = {0, 1, -1};
                byte[] reply = directory.request(target, "echo", data).get(10, TimeUnit.SECONDS);
                if (!Arrays.equals(data, reply)) throw new AssertionError("Echo changed the payload");
                client.map("orders").put("A", "ok");
            }
            return;
        }

        try (var node = LegioNode.start(config.service(ECHO).build())) {
            var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            var peer = node.localMember();
            var client = new ProcessBuilder(java, "--module-path", args[0], "--add-modules", "io.fginc.legio",
                    args[1], cluster, "127.0.0.1:" + peer.port(), peer.uuid()).inheritIO().start();
            try {
                if (!client.waitFor(45, TimeUnit.SECONDS) || client.exitValue() != 0) {
                    throw new AssertionError("Standalone client failed");
                }
            } finally {
                if (client.isAlive()) client.destroyForcibly().waitFor();
            }
            if (!"ok".equals(node.map("orders").get("A"))) throw new AssertionError("Missing client write");
        }
    }
}
