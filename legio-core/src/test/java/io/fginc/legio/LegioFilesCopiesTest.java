package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.files.api.LegioFiles;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** An upload is confirmed once its copies are written: losing one node then loses no confirmed file. */
class LegioFilesCopiesTest {

    private static final int SIZE = 64 * 1024;
    private static final int FILES = 20;

    private final List<LegioNode> started = new ArrayList<>();
    private final String cluster = "copies-" + UUID.randomUUID();

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    /** One node has room for no block: whatever is confirmed must survive the loss of the other. */
    @Test
    void aConfirmedFileSurvivesTheLossOfANodeWhenTheOtherWasFull() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode roomy = start(config(ports[0], ports));
        LegioNode full = start(config(ports[1], ports).fileStorageMaxBytes(1));
        awaitSafe(roomy, 2);

        List<Integer> confirmed = upload(LegioFiles.on(roomy, "docs"));
        assertEquals(List.of(), confirmed, "no block has its two copies: no upload may succeed");
        assertEquals(List.of(), LegioFiles.on(roomy, "docs").list(""), "a refused upload publishes nothing");
        assertEquals(0, roomy.node().blocks().blockCount(), "nor leaves a block behind");
        assertEquals(0, full.node().blocks().blockCount());
    }

    @Test
    void everyConfirmedFileIsReadAfterAnyNodeCrashes() throws Exception {
        for (int lost = 0; lost < 3; lost++) {
            int[] ports = TestPorts.free(3);
            List<LegioNode> nodes = new ArrayList<>();
            for (int port : ports) {
                nodes.add(start(config(port, ports).clusterName(cluster + lost)));
            }
            awaitSafe(nodes.getFirst(), 3);
            List<Integer> confirmed = upload(LegioFiles.on(nodes.getFirst(), "docs"));
            assertEquals(FILES, confirmed.size());
            nodes.remove(lost).node().crash();
            LegioNode survivor = nodes.getFirst();
            await("the crash is seen", () -> survivor.info().members().size() == 2);
            for (int i : confirmed) {
                assertArrayEquals(
                        content(i),
                        LegioFiles.on(survivor, "docs").newInputStream("f" + i).readAllBytes(),
                        "f" + i);
            }
        }
    }

    @Test
    void aRefusedReplacementKeepsThePreviousContent() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(config(ports[0], ports));
        LegioNode b = start(config(ports[1], ports).fileStorageMaxBytes(SIZE + 4096));
        awaitSafe(a, 2);
        LegioFiles docs = LegioFiles.on(a, "docs");
        docs.write("f", new ByteArrayInputStream(content(1)));
        IOException refused =
                assertThrows(IOException.class, () -> docs.write("f", new ByteArrayInputStream(content(2))));
        assertTrue(refused.getMessage().contains("full"), refused.getMessage());
        assertArrayEquals(
                content(1), LegioFiles.on(b, "docs").newInputStream("f").readAllBytes());
        assertEquals(1, b.node().blocks().blockCount());
    }

    @Test
    void aLoneNodeTakesUploads() throws Exception {
        LegioNode alone = start(config(TestPorts.one()));
        await("ready", alone::isReady);
        assertEquals(FILES, upload(LegioFiles.on(alone, "docs")).size());
        assertFalse(alone.info().redundancy() == Redundancy.SAFE, "one copy where two are configured");
        await("no block has its second copy", () -> alone.info().blocksAtRisk() == FILES);
    }

    @Test
    void oneCopyIsEnoughWhenAskedFor() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode roomy = start(config(ports[0], ports).fileMinCopies(1));
        start(config(ports[1], ports).fileMinCopies(1).fileStorageMaxBytes(1));
        awaitSafe(roomy, 2);
        List<Integer> confirmed = upload(LegioFiles.on(roomy, "docs"));
        assertFalse(confirmed.isEmpty(), "files whose primary has room are taken without their backup");
        for (int i : confirmed) {
            assertArrayEquals(
                    content(i),
                    LegioFiles.on(roomy, "docs").newInputStream("f" + i).readAllBytes());
        }
    }

    /** The partitions stay complete: only the block count tells that losing a node would lose files. */
    @Test
    void blocksLackingACopyAreReportedUntilTheyHaveIt() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode roomy = start(config(ports[0], ports).fileMinCopies(1));
        LegioNode full = start(config(ports[1], ports).fileMinCopies(1).fileStorageMaxBytes(1));
        awaitSafe(roomy, 2);
        List<Integer> confirmed = upload(LegioFiles.on(roomy, "docs"));
        assertFalse(confirmed.isEmpty());
        for (LegioNode node : List.of(roomy, full)) {
            await("every file has one copy only", () -> {
                ClusterInfo info = node.clusterInfo().join();
                return info.blocksAtRisk() == confirmed.size() && info.redundancy() == Redundancy.AT_RISK;
            });
        }

        full.close();
        LegioNode replacement = start(config(ports[1], ports).fileMinCopies(1));
        awaitSafe(replacement, 2);
        assertEquals(0, replacement.clusterInfo().join().blocksAtRisk());
        assertEquals(confirmed.size(), replacement.node().blocks().blockCount());
    }

    /** The missing copy is made again on the same node once deletions free room for it. */
    @Test
    void aCopyRefusedForLackOfRoomIsMadeOnceThereIsRoom() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode roomy = start(config(ports[0], ports).fileMinCopies(1));
        start(config(ports[1], ports).fileMinCopies(1).fileStorageMaxBytes(3 * (SIZE + 4096)));
        awaitSafe(roomy, 2);
        LegioFiles docs = LegioFiles.on(roomy, "docs");
        List<Integer> confirmed = upload(docs);
        await("blocks lack a copy", () -> roomy.clusterInfo().join().blocksAtRisk() > 0);
        for (int i : confirmed.subList(2, confirmed.size())) {
            docs.delete("f" + i);
        }
        awaitSafe(roomy, 2);
        assertEquals(0, roomy.clusterInfo().join().blocksAtRisk());
    }

    /** Blocks on their way to a backup are not missing. */
    @Test
    void uploadsAndDeletionsInProgressRaiseNoAlarm() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(config(ports[0], ports));
        start(config(ports[1], ports));
        awaitSafe(a, 2);
        LegioFiles docs = LegioFiles.on(a, "docs");
        long end = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (System.nanoTime() < end) {
            assertEquals(FILES, upload(docs).size());
            assertEquals(0, a.clusterInfo().join().blocksAtRisk());
            for (int i = 0; i < FILES; i++) {
                docs.delete("f" + i);
            }
            assertEquals(0, a.clusterInfo().join().blocksAtRisk());
        }
    }

    @Test
    void aNumberOfCopiesIsFirmOnALoneNode() throws Exception {
        LegioNode alone = start(config(TestPorts.one())
                .fileMinCopies(2)
                .callTimeout(Duration.ofMillis(500))
                .operationTimeout(Duration.ofSeconds(1)));
        await("ready", alone::isReady);
        IOException refused = assertThrows(
                IOException.class, () -> LegioFiles.on(alone, "docs").write("f", new ByteArrayInputStream(content(1))));
        assertTrue(refused.getMessage().contains("requires 2 copies"), refused.getMessage());
        assertEquals(List.of(), LegioFiles.on(alone, "docs").list(""));
    }

    @Test
    void moreCopiesThanKeptAreRefusedAtStart() {
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder()
                        .environment(java.util.Map.of("LEGIO_BACKUP_COUNT", "1", "LEGIO_FILES_MIN_COPIES", "3"))
                        .build());
        assertTrue(e.getMessage().contains("backupCount"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> LegioConfig.builder().fileMinCopies(0));
    }

    private static List<Integer> upload(LegioFiles files) {
        List<Integer> confirmed = new ArrayList<>();
        for (int i = 0; i < FILES; i++) {
            try {
                files.write("f" + i, new ByteArrayInputStream(content(i)));
                confirmed.add(i);
            } catch (IOException refused) {
                // not confirmed: nothing is promised
            }
        }
        return confirmed;
    }

    private static byte[] content(int seed) {
        byte[] bytes = new byte[SIZE];
        new Random(seed).nextBytes(bytes);
        return bytes;
    }

    private LegioNode start(LegioConfig.Builder builder) {
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private LegioConfig.Builder config(int port, int... seeds) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName(cluster)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofSeconds(1));
        for (int seed : seeds) {
            builder.seeds("127.0.0.1:" + seed);
        }
        return builder;
    }

    private static void awaitSafe(LegioNode node, int members) throws InterruptedException {
        await("a safe cluster of " + members, () -> {
            ClusterInfo info = node.clusterInfo().join();
            return info.members().size() == members && info.redundancy() == Redundancy.SAFE;
        });
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("Timed out waiting for " + what);
            }
            Thread.sleep(50);
        }
    }
}
