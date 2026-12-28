package io.fginc.legio.examples.cluster;

import io.fginc.legio.BackupInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.api.LegioException;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * A backup of the persistent maps, taken while a client writes, restored into another cluster.
 *
 * <p>{@code legio.backupMaps(dir)} turns the cluster {@code PASSIVE} until the backup is written:
 * writes are refused meanwhile (the client below retries them), so the backup holds every write
 * acknowledged before it, and none after. It pulls every copy of each partition and writes one file
 * per partition, then a manifest. {@code legio.restoreMaps(dir)} merges these files into the copies
 * of another cluster with the same partition count; an entry written there since keeps its newer
 * value. The HTTP API ({@code POST /cluster/persistence/backup?name=}) and {@code legio backup} do
 * the same under {@code LEGIO_BACKUP_DIR}.
 *
 * <p>What you should see: the client's writes refused during the backup, the backup holding an
 * unbroken run of them, then the second cluster reading exactly what the backup holds.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=backup}.
 */
public final class BackupDemo {

    private static final int ORDERS = 10_000;

    private BackupDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("backup");
    }

    public static void run(DemoOutput out) throws Exception {
        Path dirs = Files.createTempDirectory("legio-backup-demo");
        try (DemoCluster first = DemoCluster.withSlots(3);
                DemoCluster second = DemoCluster.withSlots(2)) {
            LegioNode a = first.start(0, persistent(dirs.resolve("first-1")));
            LegioNode b = first.start(1, persistent(dirs.resolve("first-2")));
            LegioNode c = first.start(2, persistent(dirs.resolve("first-3")));
            first.awaitMembers(3, a, b, c);
            LegioMap<Integer, String> orders = a.memberMap("orders");
            IntStream.range(0, ORDERS).parallel().forEach(i -> orders.set(i, "order " + i));
            out.step(String.format(Locale.ROOT, "3 members, %,d orders in the persistent map", ORDERS));

            // A client numbers its writes: tick n is written once tick n - 1 is acknowledged.
            LegioMap<Integer, String> ticks = b.memberMap("orders");
            AtomicBoolean writing = new AtomicBoolean(true);
            AtomicInteger acknowledged = new AtomicInteger();
            AtomicInteger refused = new AtomicInteger();
            Thread client = Thread.ofVirtual().start(() -> {
                int next = 0;
                while (writing.get()) {
                    try {
                        ticks.set(-1 - next, "tick " + next);
                        acknowledged.set(++next);
                    } catch (LegioException passive) {
                        refused.incrementAndGet();
                        pause();
                    }
                }
            });
            Await.until("the client writes", () -> acknowledged.get() > 100);

            out.step("node 3 backs the persistent maps up while the client writes");
            int before = acknowledged.get();
            BackupInfo backup = c.backupMaps(dirs.resolve("backup"));
            int after = acknowledged.get();
            writing.set(false);
            client.join();
            out.printf(
                    "%,d entries (%,d KiB, %d partition files) in %d ms; %,d client writes refused meanwhile",
                    backup.entries(),
                    backup.bytes() / 1024,
                    backup.partitions(),
                    backup.took().toMillis(),
                    refused.get());
            long inBackup = backup.entries() - ORDERS;
            out.printf(
                    "the backup holds ticks 0 to %d; %,d were acknowledged before it, %,d when it returned",
                    inBackup - 1, before, after);
            Expect.that(
                    inBackup >= before && inBackup <= after + 1,
                    "the backup holds every write acknowledged before it, none after");

            out.step("a second, empty cluster restores the backup");
            LegioNode d = second.start(0, persistent(dirs.resolve("second-1")));
            LegioNode e = second.start(1, persistent(dirs.resolve("second-2")));
            second.awaitMembers(2, d, e);
            Await.until(
                    "the persistent maps served",
                    () -> d.persistence().phase() == PersistenceInfo.Phase.SERVING
                            && e.persistence().phase() == PersistenceInfo.Phase.SERVING);
            BackupInfo restored = e.restoreMaps(dirs.resolve("backup"));
            out.printf(
                    "restored %,d entries in %d ms",
                    restored.entries(), restored.took().toMillis());
            Map<Integer, String> copy = d.memberMap("orders");
            long ordersBack = IntStream.range(0, ORDERS)
                    .filter(i -> ("order " + i).equals(copy.get(i)))
                    .count();
            long ticksBack = IntStream.range(0, (int) inBackup)
                    .filter(i -> ("tick " + i).equals(copy.get(-1 - i)))
                    .count();
            out.printf(
                    "the second cluster reads %,d orders and %,d ticks, %,d entries in all",
                    ordersBack, ticksBack, copy.size());
            Expect.that(ordersBack == ORDERS && ticksBack == inBackup, "every entry of the backup is restored");
            Expect.that(copy.size() == backup.entries(), "nothing written after the backup is restored");
        } finally {
            try (Stream<Path> files = Files.walk(dirs)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static UnaryOperator<LegioConfig.Builder> persistent(Path dir) {
        return config -> config.persistentMaps("orders").persistenceDir(dir);
    }

    private static void pause() {
        try {
            Thread.sleep(2);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
