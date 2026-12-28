package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Persistent maps: every data member is killed ({@code kill -9}), all restart on their data
 * directories, and the map is back, every entry.
 *
 * <p>A map is persistent when its settings say so ({@code MapConfig.builder().persistent(true)}) or
 * when its name is in {@code LEGIO_PERSISTENT_MAPS} ({@code LegioConfig.Builder#persistentMaps}).
 * Each data member then appends every change of the map to a journal of its partition, under its
 * data directory ({@code <data dir>/maps}, or {@code LEGIO_PERSISTENCE_DIR}), and folds the
 * journals into snapshots. {@code LEGIO_PERSISTENCE_SYNC=always} acknowledges a write once it is
 * synced to disk on every copy that took it; the default, {@code interval}, syncs every 100 ms.
 * A killed process loses nothing in either mode: the operating system still writes what it was
 * given.
 *
 * <p>Here the three data members run in JVMs of their own, so that they can be killed like crashed
 * machines; the demo's JVM holds a lite member, the application, which writes 1,000 orders to the
 * persistent map {@code orders} and 1,000 entries to the ordinary map {@code cache}.
 *
 * <p>After the kills, one member starts first. A member that restarts with persistent maps waits
 * for the data members it ran with (at most {@code LEGIO_PERSISTENCE_RECOVERY_TIMEOUT_MS}, 5
 * minutes by default) before serving them: a copy it lacks may be on one of them. Until then it
 * holds no partition.
 *
 * <p>What you should see: a read of {@code orders} waits while the first member is alone, answers
 * once the two others are back, then the 1,000 orders read back, and the {@code cache} is empty:
 * only the persistent map survives.
 *
 * <p>Run it: {@code ./gradlew :legio-examples:run -Pdemo=persistence}.
 */
public final class PersistenceDemo {

    private static final int ENTRIES = 1_000;
    private static final int DATA_MEMBERS = 3;

    private PersistenceDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("persistence");
    }

    public static void run(DemoOutput out) throws Exception {
        Path dataDirs = Files.createTempDirectory("legio-persistence-demo");
        try (DemoCluster cluster = DemoCluster.withSlots(DATA_MEMBERS + 1)) {
            List<ChildNode> members = new ArrayList<>();
            for (int i = 0; i < DATA_MEMBERS; i++) {
                members.add(cluster.startInChildJvm(i, settings(dataDirs, i)));
            }
            // The read below is asked before the last JVMs start and answers once they are back: give it the
            // time they may take to start, then to recover, on a loaded machine.
            LegioNode application = cluster.start(
                    DATA_MEMBERS, config -> config.liteMember(true).operationTimeout(Await.TIMEOUT.multipliedBy(2)));
            cluster.awaitMembers(DATA_MEMBERS + 1, application);
            DemoCluster.awaitRedundancy(application, Redundancy.SAFE);

            Map<Integer, String> orders = application.memberMap("orders");
            Map<Integer, String> cache = application.memberMap("cache");
            // In one call each: a write at a time would wait for the disks 1,000 times in a row.
            orders.putAll(entries("order "));
            cache.putAll(entries("cached "));
            out.step(String.format(
                    Locale.ROOT,
                    "%d data members, %,d orders (persistent) and %,d cache entries",
                    DATA_MEMBERS,
                    ENTRIES,
                    ENTRIES));

            out.step("kill -9 of every data member");
            for (ChildNode member : members) {
                member.kill();
            }
            Await.until(
                    "the application sees no data member",
                    () -> application.members().size() == 1);
            out.printf(
                    "the application is alone: %d member", application.members().size());

            out.step("one data member starts again, alone, on its data directory");
            long started = System.nanoTime();
            cluster.startInChildJvm(DATA_MEMBERS - 1, settings(dataDirs, DATA_MEMBERS - 1));
            cluster.awaitMembers(2, application);
            long asked = System.nanoTime();
            CompletableFuture<String> read = CompletableFuture.supplyAsync(() -> orders.get(0));
            Thread.sleep(1_000);
            out.printf("a read of orders waits for the members the cluster ran with: done = %s", read.isDone());
            Expect.that(!read.isDone(), "the persistent map waits for every member it ran with");

            out.step("the two others start again");
            cluster.startInChildJvms(Map.of(0, settings(dataDirs, 0), 1, settings(dataDirs, 1)));
            String first = read.get(30, TimeUnit.SECONDS);
            out.printf("the waiting read answers %s after %d ms", first, (System.nanoTime() - asked) / 1_000_000);
            Expect.that("order 0".equals(first), "the waiting read answers with the recovered order");
            cluster.awaitMembers(DATA_MEMBERS + 1, application);
            DemoCluster.awaitRedundancy(application, Redundancy.SAFE);
            out.printf("back and SAFE in %d ms (JVM starts included)", (System.nanoTime() - started) / 1_000_000);

            long found = IntStream.range(0, ENTRIES)
                    .filter(i -> ("order " + i).equals(orders.get(i)))
                    .count();
            out.printf("orders read back: %,d of %,d", found, ENTRIES);
            out.printf("cache entries read back: %,d", cache.size());
            Expect.that(found == ENTRIES, "every order survives the kill -9 of every data member");
            Expect.that(cache.isEmpty(), "a map that is not persistent starts empty");
        } finally {
            try (Stream<Path> files = Files.walk(dataDirs)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static Map<Integer, String> entries(String prefix) {
        return IntStream.range(0, ENTRIES).boxed().collect(Collectors.toMap(i -> i, i -> prefix + i));
    }

    /** The settings of data member {@code i}: its own data directory, the persistent map, writes synced. */
    private static Map<String, String> settings(Path dataDirs, int i) {
        return Map.of(
                "LEGIO_PERSIST_IDENTITY", "true",
                "LEGIO_DATA_DIR", dataDirs.resolve("node-" + i).toString(),
                "LEGIO_PERSISTENT_MAPS", "orders",
                "LEGIO_PERSISTENCE_SYNC", "always");
    }
}
