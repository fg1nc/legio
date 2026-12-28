package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.Redundancy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class IncidentHistoryTest {
    private final IncidentHistory history = new IncidentHistory(new Observatory());
    private static final Member SELF = new Member("observer-private", "localhost", 5701, false);
    private static final Member PEER = new Member("peer", "localhost", 5702, false);

    private static MemberInfo member(Member m, long generation) {
        return new MemberInfo(
                m,
                m.equals(SELF),
                MemberInfo.State.ALIVE,
                generation,
                0,
                0,
                0,
                Optional.empty(),
                Map.of("secret", "sentinel", "url", "http://priv.internal:9000"));
    }

    private static ClusterInfo view(String name, long generation, boolean joined, boolean complete) {
        var local = member(SELF, generation);
        return new ClusterInfo(
                name,
                "1",
                1,
                1,
                SELF,
                complete,
                joined ? List.of(local, member(PEER, 1)) : List.of(local),
                joined ? Redundancy.SAFE : Redundancy.AT_RISK,
                joined ? 0 : 1,
                joined ? List.of() : List.of(new MigrationInfo(0, SELF)),
                List.of(new io.fginc.legio.MapInfo("private-map", 5, 1024)),
                List.of(new PartitionInfo(0, List.of(joined ? PEER : SELF), 1, Map.of())));
    }

    @Test
    void diagnosticIncludesOnlyFixedCategoriesCountsAndAliases() throws Exception {
        var export = new SupportBundle(history);
        assertNull(export.archive(System.nanoTime()));
        history.record(view("private-cluster", 1, false, true), 100);
        history.record(view("private-cluster", 1, true, false), 200);
        history.gap(300);
        assertNull(export.archive(System.nanoTime() - java.util.concurrent.TimeUnit.SECONDS.toNanos(3)));
        var bytes = export.archive(System.nanoTime());
        assertTrue(bytes.length < SupportBundle.MAX_BYTES);
        Map<String, String> files = new java.util.HashMap<>();
        try (var zip = new java.util.zip.ZipInputStream(new java.io.ByteArrayInputStream(bytes))) {
            for (var entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                String content = new String(zip.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
                for (String excluded : List.of(
                        "private",
                        "localhost",
                        ":5701",
                        ":5702",
                        "peer",
                        "priv.internal",
                        "secret",
                        "sentinel",
                        "http://")) assertFalse(content.contains(excluded), entry.getName() + " leaked " + excluded);
                files.put(entry.getName(), content);
            }
        }
        assertEquals(
                java.util.Set.of("configuration.json", "events.json", "topology.json", "observer.json"),
                files.keySet());
        assertTrue(files.get("configuration.json").contains("\"interrupted\":true"));
        assertTrue(files.get("topology.json").contains("\"id\":\"n2\""));
        assertTrue(files.get("topology.json").contains("\"primaryBytes\":null"));
        assertTrue(files.get("topology.json").contains("\"redundancy\":null"));
        assertTrue(files.get("events.json").contains("\"category\":\"JOIN\",\"member\":\"n2\""));
        assertTrue(files.get("observer.json").contains("\"heapUsed\":"));
    }

    @Test
    void tracksChangesGapsAndPartialViewsWithoutAttributes() {
        history.record(view("a", 1, false, true), 100);
        history.gap(200);
        history.gap(300);
        history.record(view("a", 1, true, true), 9000);
        history.record(view("a", 1, false, false), 9100);
        var s = history.snapshot();
        for (String event : List.of(
                "Membre détecté",
                "Membre absent",
                "Changement de primaire",
                "#0",
                "\"partitions\":[0]",
                "Transferts en cours",
                "AT_RISK → SAFE",
                "Reprise",
                "Collecte interrompue",
                "\"member\":\"peer\"",
                "\"transfers\":null")) assertTrue(s.contains(event), event + " missing from " + s);
        assertEquals(s.indexOf("Collecte interrompue"), s.lastIndexOf("Collecte interrompue"));
        assertFalse(s.contains("sentinel"));
    }

    @Test
    void rotatesBothBuffersAndResetsOnSourceOrClockChange() {
        for (int i = 1; i <= IncidentHistory.CAPACITY + 1; i++) history.record(view("old", 1, i % 2 == 0, true), i);
        var s = history.snapshot();
        assertEquals(IncidentHistory.CAPACITY, s.split("\"t\":").length - 1);
        assertEquals(IncidentHistory.EVENTS, s.split("\"title\":").length - 1);
        assertFalse(s.contains("\"t\":1,"));
        history.record(view("new", 1, false, true), 1000);
        assertFalse(history.snapshot().contains("old"));
        assertFalse(history.snapshot().contains("peer"));
        history.record(view("new", 2, false, true), 1001);
        assertFalse(history.snapshot().contains("\"t\":1000,"));
        history.record(view("new", 2, false, true), 999);
        assertFalse(history.snapshot().contains("\"t\":1001,"));
    }
}
