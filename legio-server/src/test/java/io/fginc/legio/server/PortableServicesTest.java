package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Administration;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.Observation;
import io.fginc.legio.api.Services;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.operations.DurableSubmissions;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60)
class PortableServicesTest {
    private static LegioConfig.Builder member(String cluster, int port) {
        return LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .port(port)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
    }

    private static URI url(HttpApi server) {
        return URI.create("http://127.0.0.1:" + server.port());
    }

    private static Services.Event next(Services.Feed feed) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(6).toNanos();
        do {
            var event = feed.poll();
            if (event != null) return event;
        } while (System.nanoTime() < until);
        return fail("Event not delivered");
    }

    private static void exercise(Legio client, String name, Path dir) throws Exception {
        assertFalse(client.nextId().isBlank());
        var count = client.counter(name);
        assertEquals(3, count.addAndGet(3));
        assertEquals(2, count.decrementAndGet());
        var set = client.crdtSet(name);
        assertTrue(set.add("é\n"));
        assertTrue(set.add(""));
        assertEquals(List.of("", "é\n"), set.values());
        assertTrue(set.remove(""));
        var queue = client.queue(name, 1);
        assertTrue(queue.offer("a\n"));
        assertFalse(queue.offer("b"));
        Thread.currentThread().interrupt();
        try {
            assertThrows(InterruptedException.class, () -> queue.poll(Duration.ofSeconds(1)));
        } finally {
            Thread.interrupted();
        }
        assertEquals("a\n", queue.peek());
        assertEquals("a\n", queue.poll());
        assertNull(queue.poll(Duration.ofMillis(15)));
        assertThrows(IllegalArgumentException.class, () -> queue.poll(Duration.ofMillis(-1)));
        var topic = client.topic(name, 2);
        assertEquals(0, topic.publish("a"));
        long cursor;
        var first = topic.subscribe();
        try (first) {
            cursor = next(first).cursor();
        }
        assertThrows(IllegalStateException.class, first::poll);
        topic.publish("b");
        topic.publish("c");
        topic.publish("d");
        try (var feed = topic.subscribe(cursor)) {
            var gap = next(feed);
            assertEquals(Services.Kind.LOST, gap.kind());
            assertEquals(1, gap.count());
            assertEquals("c", next(feed).value());
            assertEquals("d", next(feed).value());
        }
        try (var changes = client.watch(name, "key")) {
            client.map(name).put("other", "skip");
            client.map(name).put("key", "été\n");
            var event = next(changes);
            assertEquals("key", event.key());
            assertEquals("été\n", event.value());
            assertEquals(Services.Kind.ADDED, event.kind());
        }
        var observe = client.observe();
        var snapshot = observe.clusterInfo();
        assertEquals(2, snapshot.members().size());
        assertEquals(snapshot.local().uuid(), observe.jvmInfo(snapshot.local()).uuid());
        assertNotNull(observe.route(name, "key").ownerUuid());
        assertEquals(2, observe.stats(name).entries());
        assertEquals(snapshot.local(), observe.persistence().observer());
        assertEquals(snapshot.local(), observe.stats(name).observer());
        assertEquals(snapshot.local(), observe.route(name, "key").observer());
        assertEquals(snapshot.local(), observe.maintenanceStatus().observer());
        assertNotNull(observe.maintenanceStatus().phase());
        var tree = io.fginc.legio.operations.FileAccess.on(client).files(name);
        tree.createDirectories("/docs");
        var source = Files.writeString(dir.resolve(name), "été\n");
        assertEquals(Files.size(source), tree.upload("/docs/report", source));
        assertTrue(io.fginc.legio.operations.FileAccess.on(client).fileTrees().contains(name));
        assertEquals("été\n", tree.preview("/docs/report").text());
        assertEquals(Files.size(source), tree.stat("/docs/report").size());
        assertEquals(1, tree.directory("/docs").size());
        tree.move("/docs/report", "/docs/renamed");
        var target = dir.resolve(name + ".copy");
        tree.download("/docs/renamed", target);
        assertEquals(-1, Files.mismatch(source, target));
        tree.delete("/docs/renamed");
        assertEquals(List.of(), tree.list("/docs"));
    }

    @Test
    void sharedContract(@TempDir Path folder) throws Exception {
        var ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        try (var node = LegioNode.start(member(cluster, ports[0]).build());
                var lite = LegioNode.start(member(cluster, ports[1])
                        .liteMember(true)
                        .seeds("127.0.0.1:" + ports[0])
                        .build());
                var server = HttpApi.local(node);
                var remote = Nuntius.connect(url(server))) {
            while (node.members().size() != 2 || lite.members().size() != 2 || !lite.isReady()) Thread.sleep(20);
            exercise(node, "full", folder);
            exercise(lite, "lite", folder);
            exercise(remote, "remote", folder);
            var numbers = node.<Integer>memberQueue("numbers", 4);
            numbers.add(42);
            assertThrows(
                    ClassCastException.class, () -> node.queue("numbers", 4).poll());
            assertEquals(
                    409,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> remote.queue("numbers", 4).poll())
                            .statusCode());
            assertEquals(42, numbers.poll());
        }
    }

    @Test
    void adminIsScopedAndStaleProcessesAreRejected() throws Exception {
        String token = "operator-token-0123456789", readerToken = "reader-token-0123456789";
        var security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_TOKEN", token, "LEGIO_HTTP_CLIENTS", "reader:" + readerToken + ":read=docs"));
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var server = HttpApi.local(node, security, false);
                var operator = Nuntius.connect(url(server), token);
                var reader = Nuntius.connect(url(server), readerToken)) {
            var local = operator.observe().info().local();
            var stale = new Observation.Target(local.uuid(), local.generation() + 1);
            assertEquals(
                    409,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> operator.admin().startMaintenance(stale))
                            .statusCode());
            assertFalse(node.inMaintenance());
            assertEquals(local, operator.admin().previewMaintenance(local).target());
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.observe().info())
                            .statusCode());
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.admin().setClusterState(Administration.State.PASSIVE))
                            .statusCode());
            assertEquals(
                    403,
                    assertThrows(HttpStatusException.class, () -> reader.admin().startMaintenance(local))
                            .statusCode());
            assertEquals(
                    403,
                    assertThrows(HttpStatusException.class, () -> reader.admin().loadAll("docs"))
                            .statusCode());
            assertEquals(
                    403,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> reader.admin().changeIndex("docs", "city", Administration.IndexType.HASH))
                            .statusCode());
            assertEquals(
                    403,
                    assertThrows(HttpStatusException.class, () -> reader.watch("secrets", null))
                            .statusCode());
            assertEquals(0, reader.observe().stats("docs").entries());
            operator.admin().setAttribute("site", "Lyon");
            assertEquals("Lyon", node.memberAttributes().get("site"));
            operator.admin().changeIndex("docs", "city", Administration.IndexType.HASH);
            assertEquals(
                    List.of(new Observation.Index("city", "HASH")),
                    reader.observe().indexes("docs"));
            operator.admin().changeIndex("docs", "city", null);
            assertEquals(List.of(), reader.observe().indexes("docs"));
        }
    }

    @Test
    void durableBatchesNameTheSettingThatRefusesThem() throws Exception {
        String token = "operator-token-0123456789", readerToken = "reader-token-0123456789";
        var security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_TOKEN", token, "LEGIO_HTTP_CLIENTS", "reader:" + readerToken + ":read=docs"));
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var server = HttpApi.local(node, security, false);
                var open = HttpApi.local(node);
                var operator = Nuntius.connect(url(server), token);
                var reader = Nuntius.connect(url(server), readerToken);
                var anonymous = Nuntius.connect(url(open), null)) {
            refused(operator, 503, "set LEGIO_CP_VOTERS");
            refused(reader, 403, "operator token");
            refused(anonymous, 403, "operator token");
        }
        assertEquals("durable-objects", DurableBatchesApi.objects(Map.of()));
        assertEquals("risk", DurableBatchesApi.objects(Map.of("LEGIO_BATCH_OBJECTS", " risk ")));
        var reserved = assertThrows(
                IllegalArgumentException.class,
                () -> DurableBatchesApi.objects(Map.of("LEGIO_BATCH_OBJECTS", "__legio.files")));
        assertTrue(reserved.getMessage().startsWith("LEGIO_BATCH_OBJECTS"), reserved.getMessage());
    }

    private static void refused(Nuntius client, int status, String cause) {
        var refusal = assertThrows(
                HttpStatusException.class, () -> DurableSubmissions.on(client).freezeMap("docs", "docs/v1"));
        assertEquals(status, refusal.statusCode());
        assertTrue(refusal.getMessage().contains(cause), refusal.getMessage());
    }

    @Test
    void filteredCatalogAndPagesPreserveTheCallersRights() throws Exception {
        String token = "operator-token-0123456789", readerToken = "reader-token-0123456789";
        var security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_TOKEN", token, "LEGIO_HTTP_CLIENTS", "reader:" + readerToken + ":read=docs"));
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var server = HttpApi.local(node, security, false);
                var reader = Nuntius.connect(url(server), readerToken)) {
            node.map("docs").put("été +/", "Paris\n");
            node.map("docs").put("other", "absent from filter");
            node.map("secret").put("id", "hidden");
            node.replicatedMap("docs").put("a", "1");
            node.replicatedMap("docs").put("b", "2");
            var remote = reader.observe();
            assertEquals(List.of("docs"), remote.mapNames());
            var catalog = remote.maps();
            assertEquals(
                    List.of("docs"),
                    catalog.maps().stream().map(Observation.MapHealth::name).toList());
            assertEquals(2, catalog.maps().getFirst().health().entries());
            var listing =
                    remote.page("docs", Observation.MapKind.PARTITIONED, Observation.Columns.ENTRIES, "ÉTÉ +/", 0, 5);
            assertEquals(
                    node.observe()
                            .page("docs", Observation.MapKind.PARTITIONED, Observation.Columns.ENTRIES, "ÉTÉ +/", 0, 5),
                    listing);
            assertEquals(List.of(new Observation.MapRow("été +/", "Paris\n")), listing.rows());
            var keys = remote.page("docs", Observation.MapKind.REPLICATED, Observation.Columns.KEYS, "", 0, 1);
            assertTrue(keys.more());
            assertEquals(2L, keys.matched());
            assertEquals(List.of(new Observation.MapRow("a", null)), keys.rows());
            for (var kind : Observation.MapKind.values()) {
                assertEquals(
                        403,
                        assertThrows(
                                        HttpStatusException.class,
                                        () -> remote.page("secret", kind, Observation.Columns.KEYS, "", 0, 5))
                                .statusCode());
            }
        }
    }

    @Test
    void deploymentUsesTheSameClassArchiveRulesAndRequiresOperatorRights(@TempDir Path dir) throws Exception {
        String token = "operator-token-0123456789", readerToken = "reader-token-0123456789";
        var security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_TOKEN", token, "LEGIO_HTTP_CLIENTS", "reader:" + readerToken + ":read=docs"));
        Path jar = dir.resolve("example.jar");
        try (var out = new java.util.jar.JarOutputStream(Files.newOutputStream(jar));
                var in = PortableServicesTest.class.getResourceAsStream("PortableServicesTest.class")) {
            out.putNextEntry(new java.util.jar.JarEntry("io/fginc/legio/server/PortableServicesTest.class"));
            in.transferTo(out);
        }
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var server = HttpApi.local(node, security, false);
                var reader = Nuntius.connect(url(server), readerToken);
                var operator = Nuntius.connect(url(server), token)) {
            assertEquals(
                    403,
                    assertThrows(HttpStatusException.class, () -> reader.admin().deploy("archive", jar))
                            .statusCode());
            assertTrue(operator.admin().deploy("archive", jar));
            assertFalse(node.admin().deploy("archive", jar));
            assertTrue(operator.compute().undeploy("archive"));
            Files.writeString(jar, "missing classes");
            assertThrows(IllegalArgumentException.class, () -> node.admin().deploy("broken", jar));
            assertEquals(
                    400,
                    assertThrows(
                                    HttpStatusException.class,
                                    () -> operator.admin().deploy("broken", jar))
                            .statusCode());
        }
    }

    @Test
    void namedBackupsArePortableAndRestoreSafely(@TempDir Path dir) throws Exception {
        try (var node = LegioNode.start(member(UUID.randomUUID().toString(), TestPorts.one())
                        .persistentMaps("orders")
                        .persistenceDir(dir.resolve("maps"))
                        .backupDir(dir.resolve("backups"))
                        .build());
                var server = HttpApi.local(node);
                var client = Nuntius.connect(url(server))) {
            client.map("orders").put("id", "placed");
            var backup = client.admin().backupMaps("nightly");
            assertEquals(1, backup.entries());
            assertEquals("nightly", backup.name());
            assertFalse(backup.directory().isBlank());
            assertTrue(client.admin().backupMaps(null).name().startsWith("backup-"));
            assertEquals(List.of("orders"), backup.maps());
            node.map("orders").clear();
            assertEquals(1, client.admin().restoreMaps("nightly").entries());
            assertNull(node.map("orders").get("id"), "A more recent removal survives the merge");
            assertEquals(
                    400,
                    assertThrows(HttpStatusException.class, () -> client.admin().backupMaps(".."))
                            .statusCode());
        }

        try (var fresh = LegioNode.start(member(UUID.randomUUID().toString(), TestPorts.one())
                        .backupDir(dir.resolve("backups"))
                        .build());
                var server = HttpApi.local(fresh);
                var client = Nuntius.connect(url(server))) {
            assertEquals(
                    409,
                    assertThrows(HttpStatusException.class, () -> client.admin().restoreMaps("nightly"))
                            .statusCode());
            assertNull(fresh.map("orders").get("id"));
            assertEquals(
                    1,
                    client.admin()
                            .restoreMaps("nightly", Administration.Restore.ALLOW_VOLATILE_MAPS)
                            .entries());
            assertEquals("placed", fresh.map("orders").get("id"));
        }
    }
}
