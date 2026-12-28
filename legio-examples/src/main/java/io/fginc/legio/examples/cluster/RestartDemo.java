package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Locale;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * A node restarts and is still the same member: same id, same partitions, its data caught up.
 *
 * <p>Each node keeps its identity in its data directory ({@code LegioConfig.builder().dataDir(...)}
 * or {@code LEGIO_DATA_DIR}, file {@code node.id}; by default {@code ~/.legio/<cluster>/node-<n>}).
 * A node started again on the same directory is the same member, with a higher generation (the start
 * time of its new process): the others keep it in their partition table, so no other partition
 * moves. Its copies are {@code SYNCING} while they pull what was written meanwhile from the other
 * copies, then {@code ACTIVE}; each partition it is primary of takes a new epoch.
 *
 * <p>What you should see: the uuid of the third node before and after its restart, the same; its
 * generation going up; all 1,000 entries read through the restarted node.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=restart}.
 */
public final class RestartDemo {

    private static final int ENTRIES = 1_000;

    private RestartDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("restart");
    }

    public static void run(DemoOutput out) throws Exception {
        Path dataDirs = Files.createTempDirectory("legio-restart-demo");
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 =
                    cluster.start(0, config -> config.persistIdentity(true).dataDir(dataDirs.resolve("node-1")));
            cluster.start(1, config -> config.persistIdentity(true).dataDir(dataDirs.resolve("node-2")));
            LegioNode node3 =
                    cluster.start(2, config -> config.persistIdentity(true).dataDir(dataDirs.resolve("node-3")));
            cluster.awaitMembers(3, node1, node3);

            Map<Integer, String> orders = node1.memberMap("orders");
            IntStream.range(0, ENTRIES).forEach(i -> orders.put(i, "order " + i));
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            String id = node3.localMember().uuid();
            long generation = generationOf(node1, id);
            out.step(String.format(Locale.ROOT, "3 members, %,d entries; node 3 is %s", ENTRIES, id));
            out.printf("its generation, as node 1 sees it: %d", generation);

            out.step("node 3 stops, and starts again on the same data directory");
            node3.shutdown();
            LegioNode again =
                    cluster.start(2, config -> config.persistIdentity(true).dataDir(dataDirs.resolve("node-3")));
            Await.until("node 1 sees the new process", () -> generationOf(node1, id) > generation);
            DemoCluster.awaitRedundancy(again, Redundancy.SAFE);
            out.printf(
                    "node 3 is %s again: same member %b",
                    again.localMember().uuid(), id.equals(again.localMember().uuid()));
            out.printf("its generation, as node 1 sees it: %d", generationOf(node1, id));
            Expect.that(id.equals(again.localMember().uuid()), "the restarted node keeps its uuid");
            Expect.that(generationOf(node1, id) > generation, "the restarted node has a higher generation");

            Map<Integer, String> fromRestarted = again.memberMap("orders");
            long found = IntStream.range(0, ENTRIES)
                    .filter(i -> ("order " + i).equals(fromRestarted.get(i)))
                    .count();
            out.printf("node 3 reads %,d of the %,d entries", found, ENTRIES);
            Expect.that(found == ENTRIES, "no entry lost across the restart");
        } finally {
            try (Stream<Path> files = Files.walk(dataDirs)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static long generationOf(LegioNode observer, String uuid) {
        return observer.info().members().stream()
                .filter(m -> m.member().uuid().equals(uuid))
                .mapToLong(MemberInfo::generation)
                .findFirst()
                .orElse(-1);
    }
}
