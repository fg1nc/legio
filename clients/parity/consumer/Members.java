import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.Legio;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import smoke.Business;

// Java 25 launcher. Load the external consumer's Java 21 business class without Nuntius.
class Members {
    private static LegioConfig.Builder member(String cluster) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
    }

    public static void main(String[] args) throws Exception {
        String cluster = UUID.randomUUID().toString();
        try (var node = LegioNode.start(member(cluster).build());
                var lite = LegioNode.start(member(cluster)
                        .liteMember(true)
                        .seeds("127.0.0.1:" + node.localMember().address().port())
                        .build())) {
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (node.members().size() != 2 || lite.members().size() != 2 || !lite.isReady()) {
                if (System.nanoTime() >= end) throw new AssertionError("Lite member did not join");
                Thread.sleep(10);
            }
            var entries = node.map("cities");
            for (Legio member : new Legio[] {node, lite}) {
                entries.put("cross", "Python");
                node.map("ids").put("-7", Long.toString(Long.MIN_VALUE));
                Business.exercise(member);
                if (!Long.toString(Long.MAX_VALUE).equals(node.map("ids").remove("-7"))) {
                    throw new AssertionError("Unexpected encoded value");
                }
                if (!"Java".equals(entries.remove("cross"))) throw new AssertionError("Unexpected final value");
            }
        }
        System.out.println("Full and lite members OK on " + Runtime.version());
    }
}
