package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Applications.Application;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.ClusterState;
import io.fginc.legio.MapInfo;
import io.fginc.legio.MapStats;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.console.TuiScreen.Entries;
import io.fginc.legio.console.TuiScreen.Frame;
import io.fginc.legio.console.TuiScreen.Panel;
import io.fginc.legio.console.TuiScreen.View;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.jline.utils.AttributedString;
import org.junit.jupiter.api.Test;

/** The full-screen console's drawing, at fixed sizes, without a terminal. */
class TuiScreenTest {

    private static final Member A = new Member("aaaaaaaa-0000", "10.0.0.1", 5701, false);
    private static final Member B = new Member("bbbbbbbb-0000", "10.0.0.2", 5701, false);
    private static final Member LITE = new Member("cccccccc-0000", "10.0.0.3", 5701, true);

    private static TuiSnapshot snapshot() {
        List<MemberInfo> members = List.of(
                new MemberInfo(
                        A,
                        true,
                        MemberInfo.State.ALIVE,
                        1,
                        3,
                        2,
                        2,
                        Optional.of(new MemberInfo.Storage(12, 1200, 10, 1000, 0, 0)),
                        Map.of()),
                new MemberInfo(B, false, MemberInfo.State.SUSPECT, 1, 5, 2, 2, Optional.empty(), Map.of()),
                new MemberInfo(LITE, false, MemberInfo.State.ALIVE, 1, 1, 0, 0, Optional.empty(), Map.of()));
        List<PartitionInfo> partitions = List.of(
                new PartitionInfo(0, List.of(A, B)),
                new PartitionInfo(1, List.of(B, A)),
                new PartitionInfo(2, List.of(A, B), 4, Map.of(A, ReplicaState.ACTIVE, B, ReplicaState.SYNCING)),
                new PartitionInfo(3, List.of(B, A)));
        ClusterInfo info = new ClusterInfo(
                "demo",
                "0.1.0",
                4,
                1,
                A,
                false,
                members,
                Redundancy.AT_RISK,
                1,
                List.of(new MigrationInfo(2, B)),
                List.of(
                        new MapInfo("cities", 3, 120),
                        new MapInfo("__legio.service-data:collections/queues", 2, 50),
                        new MapInfo("__legio.service-data:collections/topics", 1, 20)),
                partitions);
        return new TuiSnapshot(
                info,
                ClusterState.ACTIVE,
                List.of(new TuiSnapshot.MapRow(
                        "cities", 3, 120, new MapStats(3, 3, 120, 5, 1, 3, 0, 0, 0, 0, 0, 0, 0))),
                2,
                1,
                List.of(
                        new TuiSnapshot.StructureRow("counter", "hits", 0, "42"),
                        new TuiSnapshot.StructureRow("queue", "jobs", 10, "2")),
                List.of(new Application("legio-console-abc", 7, 20_480, Instant.parse("2026-12-21T10:00:00Z"))),
                Instant.parse("2026-12-21T10:00:00Z"),
                null);
    }

    private static View view(Panel focus, Entries entries, boolean color) {
        return new View(
                snapshot(),
                focus,
                Map.of(Panel.OUTPUT, TuiScreen.FOLLOW, Panel.LOGS, TuiScreen.FOLLOW),
                0,
                entries,
                List.of("legio> put cities FR Paris", "legio> get cities FR", "Paris"),
                List.of("WARN  Membership: member 10.0.0.2:5701 suspected"),
                "legio> ",
                "get ci",
                6,
                null,
                color,
                true);
    }

    @Test
    void everyPanelFitsTheTerminal() {
        Frame frame = TuiScreen.draw(view(null, null, false), 120, 36);
        List<String> text = frame.text();
        assertEquals(36, text.size());
        for (String line : text) assertEquals(120, line.length(), "'" + line + "'");
        String screen = String.join("\n", text);
        assertTrue(
                text.getFirst().contains("cluster 'demo'  node 10.0.0.1:5701  3 members  redundancy AT_RISK  ACTIVE"),
                text.getFirst());
        for (String expected : List.of(
                " Members (3, 2 data, * this node) ",
                "10.0.0.1:5701* ALIVE   data    2    2      12   3",
                "10.0.0.2:5701  SUSPECT data    2    2       ?   5",
                "10.0.0.3:5701  ALIVE   lite    0    0       ?   1",
                "(some members did not answer: storage unknown)",
                "4 partitions, 1 backup each, redundancy AT_RISK",
                "1 at risk, 1 migration",
                "migrating p2 -> 10.0.0.2:5701",
                "p2    10.0.0.1:5701         10.0.0.2:5701 (syncing)",
                "cities       3    120 B      5      1      3",
                "cluster: 2 queues, 1 topic",
                "counter hits: 42",
                "queue jobs: 2/10",
                "legio-console-abc",
                "  7 classes, 20.0 KB, 2026-12-21 ",
                "legio> get cities FR",
                "WARN  Membership: member 10.0.0.2:5701 suspected")) {
            assertTrue(screen.contains(expected), expected + " not in\n" + screen);
        }
        assertTrue(text.get(34).contains("Esc panels"), text.get(34));
        assertEquals("legio> get ci", text.get(35).stripTrailing());
        assertEquals(35, frame.cursorRow());
        assertEquals("legio> get ci".length(), frame.cursorColumn());
        // The command line has the cursor, not a panel: no double frame.
        assertFalse(screen.contains("╔"), screen);
    }

    @Test
    void theFocusedPanelHasADoubleFrameAndHidesTheCursor() {
        Frame frame = TuiScreen.draw(view(Panel.MAPS, null, false), 120, 36);
        TuiScreen.Box maps = frame.boxes().get(Panel.MAPS);
        String top = frame.text().get(maps.row()).substring(maps.column(), maps.column() + maps.width());
        assertTrue(top.startsWith("╔═ Maps (Enter: entries) ═"), top);
        assertEquals(-1, frame.cursorRow());
        assertTrue(frame.text().get(34).contains("Enter entries"), frame.text().get(34));
    }

    @Test
    void aMapsEntriesTakeTheWholeRow() {
        Entries entries = new Entries("cities", 0, List.of("DE = Berlin", "FR = Paris", "(next: --offset 2)"));
        Frame frame = TuiScreen.draw(view(Panel.MAPS, entries, false), 100, 30);
        assertEquals(100, frame.boxes().get(Panel.MAPS).width());
        assertFalse(frame.boxes().containsKey(Panel.STRUCTURES));
        String screen = String.join("\n", frame.text());
        assertTrue(screen.contains(" Maps > cities "), screen);
        assertTrue(screen.contains("FR = Paris"), screen);
        assertTrue(screen.contains("(next: --offset 2)"), screen);
    }

    @Test
    void colorsOnlyWhenAsked() {
        Frame plain = TuiScreen.draw(view(Panel.MEMBERS, null, false), 120, 36);
        for (AttributedString line : plain.lines()) {
            assertFalse(line.toAnsi().matches("(?s).*\u001b\\[[0-9;]*3[0-7]m.*"), line.toAnsi());
        }
        Frame colored = TuiScreen.draw(view(Panel.MEMBERS, null, true), 120, 36);
        String ansi = String.join(
                "\n", colored.lines().stream().map(AttributedString::toAnsi).toList());
        assertTrue(ansi.contains("33m" + "SUSPECT"), ansi); // yellow
    }

    @Test
    void scrollingKeepsWithinTheContentAndFollowsTheEnd() {
        assertEquals(0, TuiScreen.clamp(5, 3, 10));
        assertEquals(10, TuiScreen.clamp(TuiScreen.FOLLOW, 20, 10));
        assertEquals(4, TuiScreen.clamp(4, 20, 10));
        // Partitions: 4 rows and the summary in a 5-line box scroll; the bottom frame says where.
        Frame frame = TuiScreen.draw(view(null, null, false), 100, 24);
        TuiScreen.Box partitions = frame.boxes().get(Panel.PARTITIONS);
        String bottom = frame.text().get(partitions.row() + partitions.height() - 1);
        assertTrue(bottom.contains(" 1-" + partitions.inner() + "/8 "), bottom);
    }

    @Test
    void aSmallTerminalOnlySaysSo() {
        Frame frame = TuiScreen.draw(view(null, null, false), 40, 10);
        assertEquals(10, frame.text().size());
        assertTrue(frame.text().getFirst().startsWith("Terminal too small (40x10), need 60x16"));
        assertTrue(frame.boxes().isEmpty());
    }

    @Test
    void asciiFramesWithoutUnicode() {
        View view = view(null, null, false);
        View ascii = new View(
                view.snapshot(),
                view.focus(),
                view.scroll(),
                0,
                null,
                view.output(),
                view.logs(),
                view.prompt(),
                view.input(),
                view.cursor(),
                null,
                false,
                false);
        String screen = String.join("\n", TuiScreen.draw(ascii, 100, 30).text());
        assertTrue(screen.contains("+- Members (3, 2 data, * this node) -"), screen);
        assertFalse(screen.contains("─"), screen);
    }
}
