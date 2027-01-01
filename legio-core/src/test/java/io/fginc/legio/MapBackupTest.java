package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.backup.BackupFiles;
import io.fginc.legio.spi.StoredEntry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Backup and restore of the persistent maps, on real nodes on 127.0.0.1. */
class MapBackupTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();

    @TempDir
    Path tmp;

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void aBackupIsAConsistentCutThatRestoresIntoAnotherCluster() throws Exception {
        List<LegioNode> source = cluster("source", 3);
        LegioNode a = source.getFirst();
        Map<Integer, String> orders = a.memberMap("orders");
        Map<Integer, String> cache = a.memberMap("cache");
        for (int i = 0; i < 500; i++) {
            orders.put(i, "v" + i);
        }
        for (int i = 0; i < 20; i++) {
            orders.remove(i);
            cache.put(i, "c" + i);
        }

        // A writer that writes key after key, each once the previous one is acknowledged.
        Map<Integer, String> sequence = source.get(1).memberMap("orders");
        AtomicBoolean writing = new AtomicBoolean(true);
        AtomicInteger acknowledged = new AtomicInteger();
        AtomicInteger refusals = new AtomicInteger();
        Thread writer = Thread.ofVirtual().start(() -> {
            int next = 0;
            while (writing.get()) {
                try {
                    sequence.put(10_000 + next, "s" + next);
                    acknowledged.set(++next);
                } catch (LegioException passive) {
                    refusals.incrementAndGet();
                    sleep(5);
                }
            }
        });
        await("the writer to start", () -> acknowledged.get() > 50);
        int beforeBackup = acknowledged.get();
        BackupInfo backup = source.get(2).backupMaps("first");
        int afterBackup = acknowledged.get();
        await("writes after the backup", () -> acknowledged.get() > afterBackup + 50);
        writing.set(false);
        writer.join();

        assertEquals(List.of("orders"), backup.maps());
        assertEquals(271, backup.partitions());
        assertEquals(ClusterState.ACTIVE, source.get(2).clusterState());
        await(
                "the cluster to be active everywhere",
                () -> source.stream().allMatch(n -> n.clusterState() == ClusterState.ACTIVE));

        // What the files hold: the live orders, and a prefix of the writer's sequence.
        Path dir = tmp.resolve("backups/first");
        BackupFiles.Manifest manifest = BackupFiles.readManifest(dir);
        assertEquals(backup.entries(), manifest.entries());
        List<StoredEntry> all = new ArrayList<>();
        for (int p = 0; p < manifest.partitions(); p++) {
            all.addAll(BackupFiles.readPartition(dir, p, manifest.createdAt()));
        }
        assertEquals(manifest.entries(), all.size());
        assertTrue(all.stream().allMatch(e -> e.map().equals("orders")));
        long live = all.stream().filter(e -> !e.value().removed()).count();
        int sequenced = (int) live - 480;
        assertTrue(
                sequenced >= beforeBackup && sequenced <= afterBackup + 1,
                "backup holds " + sequenced + " writes of the sequence, " + beforeBackup + " acknowledged before it, "
                        + afterBackup + " after it");

        // Restored into a new, empty cluster: the maps are what the backup holds.
        List<LegioNode> target = cluster("target", 2);
        BackupInfo restored = target.getFirst().restoreMaps(dir);
        assertEquals(backup.entries(), restored.entries());
        Map<Integer, String> copy = target.get(1).memberMap("orders");
        for (int i = 0; i < 500; i++) {
            assertEquals(i < 20 ? null : "v" + i, copy.get(i), "key " + i);
        }
        for (int i = 0; i < sequenced; i++) {
            assertEquals("s" + i, copy.get(10_000 + i), "sequence " + i);
        }
        assertNull(copy.get(10_000 + sequenced), "no write after the cut");
        assertEquals(480 + sequenced, copy.size());
        assertTrue(target.get(1).memberMap("cache").isEmpty(), "a map that is not persistent is not backed up");
    }

    @Test
    void aMissingLastPartitionDoesNotRestoreEarlierPartitions() throws IOException {
        restoreWithBadLastPartition(false);
    }

    @Test
    void aDamagedLastPartitionDoesNotRestoreEarlierPartitions() throws IOException {
        restoreWithBadLastPartition(true);
    }

    private void restoreWithBadLastPartition(boolean corrupt) throws IOException {
        Path dir = tmp.resolve("archive");
        LegioNode source = backupMember("source");
        for (int i = 0; i < 200; i++) {
            source.memberMap("orders").put(i, "order" + i);
        }
        BackupInfo backup = source.backupMaps(dir);
        int last = backup.partitions() - 1;
        assertTrue(BackupFiles.readPartition(dir, last, backup.createdAt().toEpochMilli())
                        .size()
                < 200);
        Path file = dir.resolve("partition-" + last);
        if (corrupt) {
            byte[] data = Files.readAllBytes(file);
            data[data.length - 1] ^= 1;
            Files.write(file, data);
        } else {
            Files.delete(file);
        }

        LegioNode target = backupMember("target");
        target.memberMap("orders").put(-1, "control");
        LegioException error = assertThrows(LegioException.class, () -> target.restoreMaps(dir));
        assertTrue(error.getMessage().contains(file.getFileName().toString()), error.getMessage());
        assertEquals(1, target.memberMap("orders").size());
        assertEquals("control", target.memberMap("orders").get(-1));
    }

    @Test
    void aManifestOmittingAMapCannotBypassThePreflight() throws IOException {
        Path dir = tmp.resolve("archive");
        LegioNode source = backupMember("source");
        source.memberMap("orders").put(1, "one");
        BackupInfo info = source.backupMaps(dir);
        Files.delete(dir.resolve(BackupFiles.MANIFEST));
        BackupFiles.writeManifest(
                dir,
                new BackupFiles.Manifest(
                        info.partitions(), info.createdAt().toEpochMilli(), List.of(), info.entries(), info.bytes()));

        LegioNode target = backupMember("target");
        LegioException error = assertThrows(LegioException.class, () -> target.restoreMaps(dir));
        assertTrue(error.getMessage().contains(BackupFiles.MANIFEST), error.getMessage());
        assertTrue(target.memberMap("orders").isEmpty());
    }

    @Test
    void aCommaInAVersionOneMapNameCannotDisguiseAVolatileMap() throws IOException {
        Path dir = tmp.resolve("archive");
        LegioNode source = backupMember("source", "orders,west");
        source.memberMap("orders,west").put(1, "one");
        BackupInfo info = source.backupMaps(dir);
        Files.writeString(
                dir.resolve(BackupFiles.MANIFEST),
                "format=1\npartitions=7\ncreatedAt=" + info.createdAt().toEpochMilli()
                        + "\nmaps=orders,west\nentries=1\nbytes=" + info.bytes() + "\n");

        // The two names read from the manifest are both persistent. The actual map is not.
        LegioNode target = backupMember("target", "west");
        LegioException error = assertThrows(LegioException.class, () -> target.restoreMaps(dir));
        assertTrue(error.getMessage().contains(BackupFiles.MANIFEST), error.getMessage());
        assertTrue(target.memberMap("orders,west").isEmpty());
    }

    private LegioNode backupMember(String name, String... otherPersistentMaps) {
        LegioNode member = LegioNode.start(config(TestPorts.free(1)[0], name + "-" + UUID.randomUUID(), "orders")
                .partitionCount(7)
                .persistentMaps(otherPersistentMaps)
                .persistIdentity(false)
                .persistenceDir(tmp.resolve(name))
                .build());
        started.add(member);
        await("serving", () -> member.isReady() && member.persistence().phase() == PersistenceInfo.Phase.SERVING);
        return member;
    }

    @Test
    void restoringIntoARunningClusterKeepsTheNewerWrites() {
        List<LegioNode> nodes = cluster("running", 2);
        Map<Integer, String> orders = nodes.getFirst().memberMap("orders");
        for (int i = 0; i < 100; i++) {
            orders.put(i, "old" + i);
        }
        BackupInfo backup = nodes.get(1).backupMaps(tmp.resolve("b"));
        assertEquals(100, backup.entries());
        for (int i = 0; i < 10; i++) {
            orders.put(i, "new" + i);
        }
        for (int i = 50; i < 60; i++) {
            orders.remove(i);
        }

        nodes.get(1).restoreMaps(tmp.resolve("b"));

        for (int i = 0; i < 100; i++) {
            String expected = i < 10 ? "new" + i : i >= 50 && i < 60 ? null : "old" + i;
            assertEquals(expected, orders.get(i), "key " + i);
        }
        assertEquals(90, orders.size());
    }

    @Test
    void rejectsAnyVolatileMapBeforeRestoringEvenThePersistentOnes() {
        Path dir = tmp.resolve("mixed");
        try (LegioNode source = serving(single("source", "*"))) {
            source.memberMap("orders").put(1, "order");
            source.memberMap("payments").put(2, "payment");
            source.backupMaps(dir);
        }
        try (LegioNode target = serving(single("target", "orders"))) {
            target.memberMap("orders").put(0, "existing");
            IllegalStateException error = assertThrows(IllegalStateException.class, () -> target.restoreMaps(dir));
            assertTrue(error.getMessage().contains("payments"), error.getMessage());
            assertEquals(1, target.memberMap("orders").size());
            assertEquals("existing", target.memberMap("orders").get(0));
            assertTrue(target.memberMap("payments").isEmpty());

            target.restoreMaps(dir, RestoreMode.ALLOW_VOLATILE_MAPS);
            assertEquals("payment", target.memberMap("payments").get(2));
            assertEquals(
                    List.of("orders"), target.backupMaps(tmp.resolve("again")).maps());
        }
    }

    @Test
    void restoredMapsMatchingTargetPatternsSurviveARestart() {
        Path dir = tmp.resolve("durable");
        String name = "orders,west";
        try (LegioNode source = serving(single("source", name))) {
            source.memberMap(name).put(1, "one");
            source.backupMaps(dir);
        }
        LegioConfig config = single("target", "ord*");
        try (LegioNode target = serving(config)) {
            assertEquals(List.of(name), target.restoreMaps(dir).maps());
        }
        try (LegioNode restarted = serving(config)) {
            assertEquals("one", restarted.memberMap(name).get(1));
        }
    }

    @Test
    void checksTheMapListOfVersionOneBackupsToo() throws IOException {
        Path dir = tmp.resolve("previous");
        try (LegioNode source = serving(single("source", "orders"))) {
            source.memberMap("orders").put(1, "one");
            BackupInfo backup = source.backupMaps(dir);
            Files.writeString(
                    dir.resolve(BackupFiles.MANIFEST),
                    "format=1\npartitions=7\ncreatedAt=" + backup.createdAt().toEpochMilli()
                            + "\nmaps=orders\nentries=1\nbytes=" + backup.bytes() + "\n");
        }
        try (LegioNode target = serving(single("target", "other"))) {
            assertThrows(IllegalStateException.class, () -> target.restoreMaps(dir));
            assertTrue(target.memberMap("orders").isEmpty());
            target.restoreMaps(dir, RestoreMode.ALLOW_VOLATILE_MAPS);
            assertEquals("one", target.memberMap("orders").get(1));
        }
    }

    private LegioConfig single(String name, String persistent) {
        return config(TestPorts.free(1)[0], name + "-" + UUID.randomUUID(), persistent)
                .partitionCount(7)
                .dataDir(tmp.resolve(name).resolve("node"))
                .persistenceDir(tmp.resolve(name).resolve("data"))
                .persistIdentity(true)
                .build();
    }

    private LegioNode serving(LegioConfig config) {
        LegioNode node = LegioNode.start(config);
        started.add(node);
        await("serving", () -> node.isReady() && node.persistence().phase() == PersistenceInfo.Phase.SERVING);
        return node;
    }

    @Test
    void aRestoreDoesNotReplayOldWriteBehindWritesIntoTheStore() throws Exception {
        Map<Integer, String> db = new java.util.concurrent.ConcurrentHashMap<>();
        AtomicBoolean down = new AtomicBoolean(true);
        io.fginc.legio.spi.MapStore<Integer, String> store = new io.fginc.legio.spi.MapStore<>() {
            @Override
            public String load(Integer key) {
                return db.get(key);
            }

            @Override
            public void store(Integer key, String value) throws IOException {
                if (down.get()) throw new IOException("database down");
                db.put(key, value);
            }

            @Override
            public void delete(Integer key) throws IOException {
                if (down.get()) throw new IOException("database down");
                db.remove(key);
            }
        };
        LegioConfig config = config(TestPorts.free(1)[0], "queue-" + UUID.randomUUID(), "orders")
                .persistIdentity(false)
                .persistenceDir(tmp.resolve("queue/data"))
                .tombstoneTtl(Duration.ofSeconds(1))
                .map(
                        "orders",
                        MapConfig.builder()
                                .store(MapStoreConfig.builder(store)
                                        .writeDelay(Duration.ofMillis(100))
                                        .build())
                                .build())
                .build();
        LegioNode node = serving(config);
        Map<Integer, String> orders = node.memberMap("orders");
        orders.put(1, "old"); // the database is down: the write waits in the queue
        BackupInfo backup = node.backupMaps(tmp.resolve("queued"));
        assertEquals(List.of("orders"), backup.maps());
        assertEquals(1, backup.entries());
        down.set(false);
        await("the queued write", () -> "old".equals(db.get(1)));
        orders.put(1, "new");
        await("the new write", () -> "new".equals(db.get(1)));
        sleep(2_500); // the queue's removal marker outlives the tombstone time to live no more

        node.restoreMaps(tmp.resolve("queued"));
        sleep(1_000); // several write-behind rounds

        assertEquals("new", orders.get(1));
        assertEquals("new", db.get(1));
    }

    /**
     * What the reference of maps tells an operator to do with the copies a late member set aside: start a member
     * alone on a copy of the directory, back it up, restore the backup into the cluster.
     */
    @Test
    void copiesSetAsideByALateMemberComeBackThroughABackup() throws IOException {
        String cluster = "late-" + UUID.randomUUID();
        int[] ports = TestPorts.free(3);
        List<LegioConfig> configs = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            configs.add(late(ports[i], cluster)
                    .nodeId("node-" + i)
                    .persistenceDir(tmp.resolve("late/node-" + i))
                    .seeds("127.0.0.1:" + ports[1 - i])
                    .build());
        }
        LegioNode a = LegioNode.start(configs.get(0));
        started.add(a);
        LegioNode b = serving(configs.get(1));
        await("2 members", () -> a.members().size() == 2 && b.members().size() == 2);
        Map<String, String> orders = b.memberMap("orders");
        for (String key : List.of("rewritten", "updated", "removed")) {
            orders.put(key, "both");
        }
        a.shutdown();
        await("b alone", () -> b.members().size() == 1);
        for (String key : List.of("rewritten", "updated", "added")) {
            orders.put(key, "b alone");
        }
        b.shutdown();

        LegioNode backA = serving(configs.get(0));
        Map<String, String> served = backA.memberMap("orders");
        served.put("rewritten", "a alone");
        served.remove("removed");
        sleep(3_000); // longer than the tombstone time to live
        LegioNode backB = serving(configs.get(1));
        await("2 members", () -> backA.members().size() == 2 && backB.members().size() == 2);
        Map<String, String> late = backB.memberMap("orders");
        assertEquals(Map.of("rewritten", "a alone", "updated", "both"), Map.copyOf(late));

        Path aside;
        try (var directories = Files.list(tmp.resolve("late/node-1/set-aside"))) {
            List<Path> found = directories.toList();
            assertEquals(1, found.size());
            aside = found.getFirst();
        }
        LegioNode reader = serving(late(ports[2], "reader-" + UUID.randomUUID())
                .persistenceDir(aside)
                .build());
        assertEquals(
                Map.of("rewritten", "b alone", "updated", "b alone", "added", "b alone", "removed", "both"),
                Map.copyOf(reader.<String, String>memberMap("orders")));
        reader.backupMaps(tmp.resolve("aside"));
        reader.shutdown();

        backA.restoreMaps(tmp.resolve("aside"));
        // The newest version of each entry, and the one whose removal the cluster no longer remembers.
        assertEquals(
                Map.of("rewritten", "a alone", "updated", "b alone", "added", "b alone", "removed", "both"),
                Map.copyOf(late));
    }

    private static LegioConfig.Builder late(int port, String cluster) {
        return config(port, cluster, "orders")
                .persistIdentity(false)
                .backupCount(1)
                .tombstoneTtl(Duration.ofSeconds(1))
                .persistenceRecoveryTimeout(Duration.ofSeconds(1));
    }

    @Test
    void refusesWhatItCannotDo() throws IOException {
        List<LegioNode> nodes = cluster("refusals", 1);
        LegioNode a = nodes.getFirst();
        a.<Integer, String>memberMap("orders").put(1, "one");

        assertThrows(IllegalArgumentException.class, () -> a.backupMaps("../escape"));
        assertThrows(IllegalArgumentException.class, () -> a.backupMaps(".hidden"));
        Path full = Files.createDirectories(tmp.resolve("full"));
        Files.writeString(full.resolve("other"), "x");
        assertThrows(IllegalStateException.class, () -> a.backupMaps(full));
        assertThrows(IllegalStateException.class, () -> a.restoreMaps(tmp.resolve("missing")));

        a.backupMaps(tmp.resolve("ok"));
        Path damaged = Files.createDirectories(tmp.resolve("damaged"));
        try (var files = Files.list(tmp.resolve("ok"))) {
            for (Path f : files.toList()) {
                Files.copy(f, damaged.resolve(f.getFileName()));
            }
        }
        Path file;
        try (var files = Files.list(damaged)) {
            // the only partition with an entry has the largest file
            file = files.filter(f -> f.getFileName().toString().startsWith("partition-"))
                    .max(java.util.Comparator.comparingLong(MapBackupTest::size))
                    .orElseThrow();
        }
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length - 20] ^= 1;
        Files.write(file, bytes);
        LegioException error = assertThrows(LegioException.class, () -> a.restoreMaps(damaged));
        assertTrue(error.getMessage().contains(file.getFileName().toString()), error.getMessage());

        LegioNode plain = LegioNode.start(config(TestPorts.free(1)[0], "plain-" + UUID.randomUUID(), null)
                .persistIdentity(false)
                .build());
        started.add(plain);
        assertThrows(IllegalStateException.class, () -> plain.backupMaps(tmp.resolve("none")));
        assertFalse(Files.exists(tmp.resolve("none")));
        assertThrows(IllegalStateException.class, () -> plain.restoreMaps(tmp.resolve("ok")));
    }

    // --- helpers ------------------------------------------------------------------------------

    private List<LegioNode> cluster(String name, int size) {
        String cluster = name + "-" + UUID.randomUUID();
        int[] ports = TestPorts.free(size);
        List<LegioNode> nodes = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            LegioConfig.Builder builder = config(ports[i], cluster, "orders")
                    .persistIdentity(false)
                    .persistenceDir(tmp.resolve(cluster + "/node-" + i))
                    .backupDir(tmp.resolve("backups"));
            for (int seed : ports) {
                builder.seeds("127.0.0.1:" + seed);
            }
            LegioNode legio = LegioNode.start(builder.build());
            started.add(legio);
            nodes.add(legio);
        }
        await(
                size + " members serving",
                () -> nodes.stream()
                        .allMatch(n -> n.isReady()
                                && n.members().size() == size
                                && n.persistence().phase() == PersistenceInfo.Phase.SERVING));
        return nodes;
    }

    private static LegioConfig.Builder config(int port, String cluster, String persistent) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        if (persistent != null) {
            builder.persistentMaps(persistent);
        }
        return builder;
    }

    private static long size(Path file) {
        try {
            return Files.size(file);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(50);
        }
        fail("Timed out waiting for " + what);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
