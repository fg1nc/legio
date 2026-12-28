package io.fginc.legio.server;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Loopback CP fixture for the installed Python wheel. Stdin EOF shuts down all members. */
final class CpMembers {
    private static LegioNode voter(String cluster, String name, LegioNode seed) {
        var config = LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(cluster)
                .nodeId(name)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .cpMemberCount(3)
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        if (seed != null) config.seeds("127.0.0.1:" + seed.localMember().address().port());
        return LegioNode.start(config.build());
    }

    public static void main(String[] args) throws Exception {
        String cluster = UUID.randomUUID().toString();
        var security = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", System.getenv("LEGIO_HTTP_TOKEN")));
        try (var a = voter(cluster, "submitter", null);
                var b = voter(cluster, "morning", a);
                var c = voter(cluster, "ops", a);
                var server = HttpApi.local(a, security, false);
                var reader = HttpApi.local(b, security, false)) {
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (a.members().size() != 3 || a.cp().groups().size() < 2
                    || a.cp().groups().stream().anyMatch(group -> group.leader() == null)) {
                if (System.nanoTime() >= end) throw new AssertionError("CP groups did not elect leaders");
                Thread.sleep(50);
            }
            try (var bytes = example.DeferredTask.class.getResourceAsStream("/example/DeferredTask.class")) {
                a.applications().deploy("fixture-v1", Map.of("example.DeferredTask", bytes.readAllBytes()));
            }
            System.out.println("CP ready on ports " + server.port() + " " + reader.port());
            System.in.read();
        }
    }
}
