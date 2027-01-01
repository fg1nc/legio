package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.files.api.FileTreeConfig;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.StoredEntry;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end encryption on real nodes on 127.0.0.1. The node {@code a} embeds the application and
 * holds the keys; {@code b} is a data member that only stores, with neither keys nor settings. The
 * tests read every node's partition store to prove what the members hold.
 */
class EncryptionTest {

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int MB = 1024 * 1024;

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final List<InMemoryPartitionStore> stores = new CopyOnWriteArrayList<>();
    private final String cluster = "crypto-" + UUID.randomUUID();
    private final byte[] k1 = random(32);
    private final byte[] k2 = random(32);
    private final byte[] hmac = random(32);

    @TempDir
    Path tmp;

    /** A record, so that its class name is written in its serialized form too. */
    record Order(String id, String customer, BigDecimal amount, List<String> lines) {}

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void everyOperationWorksAndNoMemberStoresAPlainKeyOrValue() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(withKeys(local(ports[0]), "k1").map("orders", encrypted()), ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<String, Order> orders = a.memberMap("orders");

        for (int i = 0; i < 200; i++) {
            assertNull(orders.put("ORD-" + i, order(i)));
        }
        assertEquals(order(7), orders.get("ORD-7"));
        assertEquals(order(7), orders.put("ORD-7", order(1007)));
        assertTrue(orders.containsKey("ORD-8"));
        assertFalse(orders.containsKey("ORD-999"));
        assertEquals(order(8), orders.putIfAbsent("ORD-8", order(0)));
        assertNull(orders.putIfAbsent("ORD-200", order(200)));
        orders.set("ORD-201", order(201));
        assertEquals(order(9), orders.replace("ORD-9", order(1009)));
        assertFalse(orders.replace("ORD-10", order(0), order(1010)));
        assertTrue(orders.replace("ORD-10", order(10), order(1010)));
        assertFalse(orders.remove("ORD-11", order(0)));
        assertTrue(orders.remove("ORD-11", order(11)));
        assertEquals(order(12), orders.remove("ORD-12"));
        assertEquals(order(1013), orders.compute("ORD-13", (k, v) -> order(v == null ? -1 : 1013)));
        assertEquals(order(1014), orders.computeIfPresent("ORD-14", (k, v) -> order(1014)));
        assertEquals(order(202), orders.computeIfAbsent("ORD-202", k -> order(202)));
        assertEquals(order(1015), orders.merge("ORD-15", order(0), (old, x) -> order(1015)));
        assertNull(orders.put("ORD-T", order(203), Duration.ofMinutes(5)));
        assertTrue(orders.containsValue(order(1010)));

        assertEquals(202, orders.size());
        Map<String, Order> copy = Map.copyOf(orders);
        assertEquals(order(1007), copy.get("ORD-7"));
        assertEquals(order(150), copy.get("ORD-150"));
        Set<String> keys = orders.keySet();
        assertTrue(keys.contains("ORD-202") && !keys.contains("ORD-11"));
        // removing through an iterator removes the plain key from the cluster
        for (Iterator<Map.Entry<String, Order>> it = orders.entrySet().iterator(); it.hasNext(); ) {
            if (it.next().getKey().endsWith("0")) {
                it.remove();
            }
        }
        assertNull(orders.get("ORD-20"));
        // b, without keys, counts the entries it stores but cannot read them
        assertEquals(orders.size(), b.<String, Order>memberMap("orders").size());
        assertNull(b.<String, Order>memberMap("orders").get("ORD-7"), "b looks the plain key up: not stored");

        List<StoredEntry> stored = stored("orders");
        assertTrue(stored.size() >= 2 * 180, "primaries and backups: " + stored.size());
        for (StoredEntry e : stored) {
            assertEquals(32, e.key().length, "keys are stored as their HMAC");
            assertNoPlainText(e, "ORD-", "Vincent", "Marchand", "EncryptionTest", "Order", "line-");
        }
    }

    @Test
    void severalEntriesAreReadAtOnceUnderTheirPlainKeys() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(withKeys(local(ports[0]), "k1").map("orders", encrypted()), ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<String, Order> orders = a.memberMap("orders");
        IntStream.range(0, 40).forEach(i -> orders.put("ORD-" + i, order(i)));

        Map<String, Order> expected = new HashMap<>();
        IntStream.range(0, 30).forEach(i -> expected.put("ORD-" + i, order(i)));
        Set<String> asked = new HashSet<>(expected.keySet());
        asked.add("ORD-999");
        assertEquals(expected, orders.getAll(asked));
        assertEquals(Map.of(), orders.getAll(Set.of("ORD-999")));
        assertEquals(40, orders.size(), "nothing removed");

        // b holds half of the primaries and no key: it finds nothing rather than sealed bytes
        assertEquals(Map.of(), b.<String, Order>memberMap("orders").getAll(asked));
    }

    @Test
    void severalEntriesAreRemovedAtOnceAndTheirValuesReturned() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(withKeys(local(ports[0]), "k1").map("orders", encrypted()), ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<String, Order> orders = a.memberMap("orders");
        IntStream.range(0, 40).forEach(i -> orders.put("ORD-" + i, order(i)));

        Map<String, Order> removed = new HashMap<>();
        IntStream.range(0, 30).forEach(i -> removed.put("ORD-" + i, order(i)));
        Set<String> asked = new HashSet<>(removed.keySet());
        asked.add("ORD-999");
        assertEquals(removed, orders.removeAll(asked));

        assertEquals(Map.of(), orders.getAll(asked));
        assertEquals(10, orders.size());
        assertEquals(order(35), orders.get("ORD-35"));
        assertEquals(Map.of(), orders.removeAll(asked), "already removed");
    }

    @Test
    void keysCanStayInClear() {
        int[] ports = TestPorts.free(2);
        MapConfig clearKeys =
                MapConfig.builder().encrypted(true).encryptKeys(false).build();
        LegioNode a = start(withKeys(local(ports[0]), "k1").map("tokens", clearKeys), ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<String, String> tokens = a.memberMap("tokens");
        IntStream.range(0, 100).forEach(i -> tokens.put("user-" + i, "token-secret-" + i));

        assertEquals("token-secret-42", tokens.get("user-42"));
        assertEquals(100, tokens.keySet().size());
        // the keys a member is primary for can be listed: they are in clear
        assertEquals(100, a.<String, String>memberMap("tokens").localKeySet().size() + localKeysOf(b, "tokens"));
        for (StoredEntry e : stored("tokens")) {
            assertTrue(new String(e.key(), StandardCharsets.UTF_8).contains("user-"), "key in clear");
            assertNoPlainText(e, "token-secret");
        }
    }

    @Test
    void concurrentConditionalWritesFromTwoNodesLoseNoUpdate() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(withKeys(local(ports[0]), "k1").map("counters", encrypted()), ports);
        LegioNode b = start(withKeys(local(ports[1]), "k1").map("counters", encrypted()), ports);
        awaitMembers(2, a, b);
        int threads = 4;
        int rounds = 150;
        ExecutorService pool = Executors.newFixedThreadPool(2 * threads);
        try {
            List<Future<Integer>> replaced = new ArrayList<>();
            for (LegioNode node : List.of(a, b)) {
                LegioMap<String, Integer> counters = node.memberMap("counters");
                for (int t = 0; t < threads; t++) {
                    replaced.add(pool.submit(() -> {
                        int wins = 0;
                        for (int i = 0; i < rounds; i++) {
                            counters.merge("merged-" + (i % 3), 1, Integer::sum); // compute loop on putIfAbsent/replace
                            Integer seen = counters.get("cas");
                            if (seen == null) {
                                counters.putIfAbsent("cas", 0);
                            } else if (counters.replace("cas", seen, seen + 1)) {
                                wins++;
                            }
                        }
                        return wins;
                    }));
                }
            }
            int wins = 0;
            for (Future<Integer> f : replaced) {
                wins += f.get(60, TimeUnit.SECONDS);
            }
            LegioMap<String, Integer> onB = b.memberMap("counters");
            int merged = onB.get("merged-0") + onB.get("merged-1") + onB.get("merged-2");
            assertEquals(2 * threads * rounds, merged);
            // every successful replace moved the value by exactly one
            assertEquals(wins, onB.get("cas"));
            assertTrue(wins > 0);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void afterARotationOldValuesStayReadableAndNewOnesUseTheNewKey() {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(withKeys(local(ports[0]), "k1").map("docs", encrypted()), ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<Integer, String> before = a.memberMap("docs");
        IntStream.range(0, 100).forEach(i -> before.put(i, "written with k1: " + i));

        // a new client JVM after the rotation: k2 is current, k1 kept to read
        KeyProvider rotated = KeyProvider.builder()
                .key("k1", k1)
                .key("k2", k2)
                .current("k2")
                .hmacKey(hmac)
                .build();
        LegioNode c =
                start(local(ports[2]).liteMember(true).keyProvider(rotated).map("docs", encrypted()), ports);
        awaitMembers(3, a, b, c);
        LegioMap<Integer, String> after = c.memberMap("docs");
        IntStream.range(0, 100).forEach(i -> assertEquals("written with k1: " + i, after.get(i)));
        IntStream.range(0, 50).forEach(i -> after.put(i, "written with k2: " + i));
        assertEquals(100, after.size());
        assertEquals(
                "written with k2: 3",
                after.entrySet().stream()
                        .filter(e -> e.getKey() == 3)
                        .findFirst()
                        .orElseThrow()
                        .getValue());

        long withK2 = stored("docs").stream()
                .filter(e ->
                        e.value().value() != null && keyIdOf(e.value().value()).equals("k2"))
                .count();
        assertEquals(2 * 50, withK2, "50 entries and their backups re-sealed with k2");
        // the old JVM, without k2, reads its old values and names the key it misses
        assertEquals("written with k1: 77", before.get(77));
        LegioException e = assertThrows(LegioException.class, () -> before.get(3));
        assertTrue(e.getMessage().contains("key 'k2'"), e.getMessage());
    }

    @Test
    void computingOnTheMembersIsRefusedWithAClearError() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(withKeys(local(ports[0]), "k1").map("secret-*", encrypted()), ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<String, Integer> scores = a.memberMap("secret-scores");
        scores.put("x", 1);
        ClusterExecutor executor = a.executor();

        PartitionMapper<String, Integer, Long> sum =
                entries -> entries.mapToLong(Map.Entry::getValue).sum();
        assertRefused(assertThrows(LegioException.class, () -> executor.aggregate("secret-scores", sum, Long::sum)));
        assertRefused(
                assertThrows(LegioException.class, () -> executor.submitToKeyOwner("secret-scores", "x", ctx -> 1)));
        assertRefused(assertThrows(LegioException.class, scores::localKeySet));
        // a task that opens the map fails the same way on a member that knows the map is encrypted
        CompletableFuture<Integer> task = executor.submitToMember(
                a.localMember(),
                ctx -> ctx.<String, Integer>map("secret-scores").size());
        ExecutionException failed = assertThrows(ExecutionException.class, () -> task.get(30, TimeUnit.SECONDS));
        assertInstanceOf(LegioException.class, failed.getCause());
        assertTrue(failed.getCause().getMessage().contains("'secret-scores' is encrypted"));
        // other maps keep working
        a.<String, Integer>memberMap("plain").put("y", 2);
        assertEquals(2L, executor.aggregate("plain", sum, Long::sum).get(30, TimeUnit.SECONDS));
    }

    @Test
    void expiryStatisticsAndClusterInfoWorkOnAnEncryptedMap() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(withKeys(local(ports[0]), "k1").map("sessions", encrypted()), ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<String, String> sessions = a.memberMap("sessions");
        IntStream.range(0, 50).forEach(i -> sessions.put("s" + i, "data" + i));
        sessions.put("short", "lived", Duration.ofMillis(300));
        assertEquals("lived", sessions.get("short"));
        await("the short-lived entry expired", () -> sessions.get("short") == null);
        // Expired is not purged yet: until the expiry sweep drops it, the entry still counts on the
        // primary and on the backup (see MapStats#entries).
        await("the expired entry purged from both copies", () -> {
            MapStats purged = sessions.stats();
            return purged.entries() == 50 && purged.backupEntries() == 50;
        });

        MapStats stats = sessions.stats();
        assertEquals(50, stats.entries());
        assertEquals(50, stats.backupEntries());
        assertTrue(stats.puts() >= 51 && stats.hits() >= 1, stats.toString());
        MapInfo info = a.clusterInfo().join().maps().stream()
                .filter(m -> m.name().equals("sessions"))
                .findFirst()
                .orElseThrow();
        assertEquals(50, info.entries());
        assertTrue(info.bytes() > 50 * (32 + 30), "HMAC key and sealed value per entry: " + info.bytes());
        sessions.clear();
        assertTrue(sessions.isEmpty());
    }

    @Test
    void misconfigurationsFailEarly() {
        IllegalArgumentException noKeys = assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .map("orders", encrypted())
                        .build());
        assertTrue(noKeys.getMessage().contains("Map 'orders' is encrypted: set a keyProvider"));
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .storagePolicy(
                                "vault",
                                FileTreeConfig.builder().encrypted(true).build())
                        .build());
        KeyProvider broken = new KeyProvider() {
            @Override
            public String currentKeyId() {
                return "k1";
            }

            @Override
            public javax.crypto.SecretKey key(String id) {
                return new javax.crypto.spec.SecretKeySpec(random(16), "AES");
            }

            @Override
            public javax.crypto.SecretKey hmacKey() {
                return new javax.crypto.spec.SecretKeySpec(hmac, "HmacSHA256");
            }
        };
        int port = TestPorts.free(1)[0];
        LegioException e = assertThrows(
                LegioException.class,
                () -> LegioNode.start(local(port).keyProvider(broken).build()));
        assertTrue(e.getMessage().contains("Key 'k1' has 16 bytes"), e.getMessage());
    }

    @Test
    void aJvmThatReadsAMapWithOtherEncryptionSettingsIsToldSo() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(
                withKeys(local(ports[0]), "k1")
                        .map(
                                "mixed",
                                MapConfig.builder()
                                        .encrypted(true)
                                        .encryptKeys(false)
                                        .build()),
                ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        b.<String, String>memberMap("mixed").put("k", "written in clear");
        LegioException e = assertThrows(
                LegioException.class, () -> a.<String, String>memberMap("mixed").get("k"));
        assertTrue(e.getMessage().contains("not encrypted"), e.getMessage());
        // and the other way round: a JVM without the settings is told the value is encrypted
        a.<String, String>memberMap("mixed").put("s", "sealed");
        LegioException plain = assertThrows(
                LegioException.class, () -> b.<String, String>memberMap("mixed").get("s"));
        assertTrue(plain.getMessage().startsWith("The stored value is encrypted"), plain.getMessage());
    }

    @Test
    void anHmacKeyThatHappensToDecodeIsStillShownInHexadecimal() {
        int[] ports = TestPorts.free(1);
        LegioNode b = start(local(ports[0]), ports);
        // stored bytes that a serializer reads as a string, under a sealed value whose header says
        // the stored key is an HMAC: as random HMAC bytes sometimes do
        byte[] key = new io.fginc.legio.internal.serial.DefaultSerializer(
                        java.util.List.of(), java.util.Map.of(), false)
                .toBytes("looks like text");
        byte[] sealed = new byte[3 + 2 + 12 + 16];
        sealed[0] = io.fginc.legio.internal.serial.DefaultSerializer.SEALED;
        sealed[1] = 1; // key protected
        sealed[2] = 2;
        sealed[3] = 'k';
        sealed[4] = '1';
        b.node().maps().invoke("orders", key, new io.fginc.legio.internal.data.MapOperation.Put(sealed));

        EntryDescription e = b.memberMap("orders").describeEntries().getFirst();
        assertTrue(e.encrypted(), e.toString());
        assertEquals(java.util.HexFormat.of().formatHex(key), e.key());
        assertNull(e.error(), e.toString());
    }

    @Test
    void aNodeWithoutTheKeysDescribesEncryptedEntriesWithoutFailing() {
        int[] ports = TestPorts.free(2);
        MapConfig clearKeys =
                MapConfig.builder().encrypted(true).encryptKeys(false).build();
        LegioNode a =
                start(withKeys(local(ports[0]), "k1").map("orders", encrypted()).map("tokens", clearKeys), ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        IntStream.range(0, 20).forEach(i -> a.<String, Order>memberMap("orders").put("ORD-" + i, order(i)));
        a.<String, String>memberMap("tokens").put("user-1", "token-secret-1");

        // the node with the keys reads the plain entries
        List<EntryDescription> plain = a.<String, Order>memberMap("orders").describeEntries();
        assertEquals(20, plain.size());
        EntryDescription seven = plain.stream()
                .filter(e -> e.key().equals("\"ORD-7\""))
                .findFirst()
                .orElseThrow();
        assertEquals(
                "EncryptionTest.Order[id=\"ORD-7\", customer=\"Hugo Garnier\", amount=12.59,"
                        + " lines=[\"line-3\", \"line-8\"]]",
                seven.value());
        assertFalse(seven.encrypted());
        assertNull(seven.error());

        // the node without them: sealed values, HMAC keys, no error, no exception
        List<EntryDescription> sealed = b.memberMap("orders").describeEntries();
        assertEquals(20, sealed.size());
        for (EntryDescription e : sealed) {
            assertTrue(e.encrypted(), e.toString());
            assertEquals("", e.value());
            assertEquals(32, e.keyBytes());
            assertEquals(64, e.key().length(), "the HMAC in hexadecimal: " + e.key());
            assertNull(e.error(), e.toString());
        }
        EntryDescription token = b.memberMap("tokens").describeEntries().getFirst();
        assertEquals("\"user-1\"", token.key(), "a key left in clear is shown");
        assertTrue(token.encrypted());
        var listing = MapInspection.page(
                b.memberMap("tokens"), io.fginc.legio.api.Observation.Columns.ENTRIES, "USER", 0, 10);
        assertEquals(List.of(new io.fginc.legio.api.Observation.MapRow("user-1", "(encrypted)")), listing.rows());
        var hidden =
                MapInspection.page(b.memberMap("orders"), io.fginc.legio.api.Observation.Columns.ENTRIES, "", 0, 25);
        assertEquals(20, hidden.rows().size());
        for (var row : hidden.rows()) {
            assertTrue(row.key().matches("[0-9a-f]{64}"));
            assertEquals("(encrypted)", row.value());
        }
        assertTrue(b.memberMap("tokens").describe("user-1").orElseThrow().encrypted());
        assertTrue(b.memberMap("orders").describe("ORD-7").isEmpty(), "b looks the plain key up: not stored");
    }

    @Test
    void anEncryptedFileTreeStoresSealedBlocksAndPathsAndReadsBackByteForByte() throws IOException {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(
                withKeys(local(ports[0]), "k1")
                        .storagePolicy(
                                "vault",
                                FileTreeConfig.builder().encrypted(true).build()),
                ports);
        LegioNode b = start(local(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioFiles vault = LegioFiles.on(a, "vault");
        LegioFiles docs = LegioFiles.on(a, "docs");
        byte[] content = new byte[9 * MB + 321];
        new Random(46).nextBytes(content);

        vault.createDirectories("rapports/2026");
        assertEquals(content.length, vault.write("rapports/2026/bilan.bin", new ByteArrayInputStream(content)));
        docs.write("visible.txt", new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        assertArrayEquals(content, readAll(vault.newInputStream("rapports/2026/bilan.bin")));
        assertEquals(List.of("bilan.bin"), vault.list("rapports/2026"));
        assertEquals(content.length, vault.size("rapports/2026/bilan.bin"));
        vault.move("rapports/2026/bilan.bin", "rapports/final.bin");
        Path nio = Path.of(URI.create("legio://" + cluster + "/vault/rapports/final.bin"));
        assertArrayEquals(content, Files.readAllBytes(nio));
        Files.copy(nio, tmp.resolve("copie.bin"));
        assertArrayEquals(content, Files.readAllBytes(tmp.resolve("copie.bin")));

        List<StoredEntry> blocks = stored("__legio.binary:files/vault/@blocks");
        assertEquals(2 * 3, blocks.size(), "3 blocks of 4 MiB and their backups");
        for (StoredEntry e : blocks) {
            byte[] sealed = e.value().value();
            assertTrue(sealed.length > 4 * MB || sealed.length < 2 * MB, "a whole block, sealed");
            for (int offset : new int[] {0, 4 * MB, 8 * MB, 9 * MB}) {
                assertFalse(contains(sealed, java.util.Arrays.copyOfRange(content, offset, offset + 32)));
            }
        }
        for (String kind : List.of("meta", "dirs", "contents", "manifests", "refs", "@blocks")) {
            for (StoredEntry e : stored("__legio.binary:files/vault/" + kind)) {
                assertEquals(32, e.key().length, kind + " keys are HMACs");
                if (e.value().value() != null) {
                    assertNoPlainText(e, "rapports", "bilan", "final");
                }
            }
        }
        // the plain tree beside it stores its names in clear, in its directory index
        assertTrue(stored("__legio.binary:files/docs/dirs").stream()
                .anyMatch(e -> e.value().value() != null
                        && contains(e.value().value(), "visible.txt".getBytes(StandardCharsets.UTF_8))));

        vault.delete("rapports/final.bin");
        assertEquals(0, a.memberMap("__legio.binary:files/vault/@blocks").size());
    }

    // --- helpers ------------------------------------------------------------------------------

    private static void assertRefused(LegioException e) {
        assertTrue(
                e.getMessage().startsWith("Map 'secret-scores' ")
                        && e.getMessage().contains("encrypt"),
                e.getMessage());
    }

    private static Order order(int i) {
        String[] customers = {"Vincent Marchand", "Léa Fournier", "Hugo Garnier", "Chloé Lambert", "Nina Rousseau"};
        return new Order(
                "ORD-" + i,
                customers[Math.floorMod(i * 7 + 3, customers.length)],
                BigDecimal.valueOf(1000L + i * 37L, 2),
                List.of("line-" + i % 4, "line-" + (i + 1) % 9));
    }

    private static MapConfig encrypted() {
        return MapConfig.builder().encrypted(true).build();
    }

    private LegioConfig.Builder withKeys(LegioConfig.Builder builder, String current) {
        return builder.keyProvider(KeyProvider.builder()
                .key("k1", k1)
                .current(current)
                .hmacKey(hmac)
                .build());
    }

    /** Every entry of {@code map} held by any node, primaries and backups. */
    private List<StoredEntry> stored(String map) {
        List<StoredEntry> all = new ArrayList<>();
        Consumer<StoredEntry> add = all::add;
        for (InMemoryPartitionStore store : stores) {
            for (int p = 0; p < 271; p++) {
                store.forEach(p, map, add);
            }
        }
        return all;
    }

    private static int localKeysOf(LegioNode node, String map) {
        return node.<String, String>memberMap(map).localKeySet().size();
    }

    /** The key id in a sealed value's header. */
    private static String keyIdOf(byte[] sealed) {
        return new String(sealed, 3, sealed[2], StandardCharsets.US_ASCII);
    }

    private static void assertNoPlainText(StoredEntry e, String... words) {
        for (String word : words) {
            byte[] needle = word.getBytes(StandardCharsets.UTF_8);
            assertFalse(contains(e.key(), needle), "key holds '" + word + "'");
            if (e.value().value() != null) {
                assertFalse(contains(e.value().value(), needle), "value holds '" + word + "'");
            }
        }
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= haystack.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    private static byte[] readAll(InputStream in) throws IOException {
        try (in) {
            return in.readAllBytes();
        }
    }

    private static byte[] random(int n) {
        byte[] bytes = new byte[n];
        RANDOM.nextBytes(bytes);
        return bytes;
    }

    private LegioConfig.Builder local(int port) {
        return LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .partitionStore(n -> {
                    InMemoryPartitionStore store = new InMemoryPartitionStore(n);
                    stores.add(store);
                    return store;
                })
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
    }

    private LegioNode start(LegioConfig.Builder builder, int... seedPorts) {
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void awaitMembers(int count, LegioNode... nodes) {
        await(count + " members", () -> {
            for (LegioNode n : nodes) {
                if (!n.isReady() || n.members().size() != count) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        fail("Timed out waiting for " + what);
    }
}
