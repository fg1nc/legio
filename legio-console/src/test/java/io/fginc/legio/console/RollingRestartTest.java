package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.reports.Json;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class RollingRestartTest implements RollingRestart.Cluster {
    private final List<String> sent = new ArrayList<>();
    private final long[] generations = {10, 20, 30, 40};
    private final String[] states = {"ACTIVE", "ACTIVE", "ACTIVE", "ACTIVE"};
    private final Member console = new Member("console", "localhost", 5000, true);
    private boolean down, copying, refused, supervised = true;
    private long clock;
    private final RollingRestart rolling = new RollingRestart(this, () -> clock);
    private String id, ticket;

    @Override
    public ClusterInfo snapshot() {
        var peers = new ArrayList<MemberInfo>();
        for (int i = 0; i < 4; i++) {
            Member server = new Member("n" + i, "localhost", 5701 + i, false);
            var attributes = new HashMap<>(Map.of(
                    "legio.type",
                    "Server",
                    "legio.supervised",
                    "true",
                    "http.url",
                    "http://localhost:" + (8080 + i) + "/"));
            if (i == 3 && !supervised) attributes.remove("legio.supervised");
            if (!states[i].equals("ACTIVE"))
                attributes.put("legio.maintenance", states[i] + "|0|0|" + System.currentTimeMillis() + "|0|");
            if (!down || i != 3)
                peers.add(new MemberInfo(
                        server,
                        false,
                        MemberInfo.State.ALIVE,
                        generations[i],
                        0,
                        0,
                        0,
                        Optional.of(MemberInfo.Storage.EMPTY),
                        attributes));
        }
        peers.add(new MemberInfo(
                console, true, MemberInfo.State.ALIVE, 42, 0, 0, 0, Optional.of(MemberInfo.Storage.EMPTY), Map.of()));
        var first = peers.get(0).member();
        var second = peers.get(1).member();
        var copies = Map.of(first, ReplicaState.ACTIVE, second, copying ? ReplicaState.SYNCING : ReplicaState.ACTIVE);
        return new ClusterInfo(
                "test",
                "dev",
                1,
                1,
                console,
                true,
                peers,
                Redundancy.SAFE,
                0,
                List.of(),
                List.of(),
                List.of(new PartitionInfo(0, List.of(first, second), 1, copies)));
    }

    @Override
    public String call(RollingRestart.Target target, String action) throws IOException {
        int server = target.member().port() - 5701;
        assertEquals(generations[server], target.generation());
        if (action != null) {
            sent.add(action + " " + target.key());
            switch (action) {
                case "start" -> states[server] = "DRAINING";
                case "restart" -> {
                    assertEquals("READY", states[server]);
                    if (refused) throw new IOException("hidden operator detail");
                    generations[server]++;
                    states[server] = "BLOCKED";
                    return "restart";
                }
                case "resume" -> {
                    assertEquals("BLOCKED", states[server]);
                    states[server] = "ACTIVE";
                }
                default -> throw new AssertionError(action);
            }
        }
        return target.member().uuid() + " " + generations[server] + " " + states[server] + " partitions=0";
    }

    private static String field(Json state, String key) {
        var m = Pattern.compile("\"" + key + "\":\"([^\"]*)\"").matcher(state.toString());
        return m.find() ? m.group(1) : null;
    }

    private void start() {
        var plan = rolling.command("plan", null, null);
        assertEquals("PLAN", field(plan, "phase"));
        id = field(plan, "id");
        assertThrows(IllegalArgumentException.class, () -> rolling.command("start", "stale", null));
        ticket = field(rolling.command("start", id, null), "ticket");
        assertTrue(sent.isEmpty());
        assertFalse(rolling.status().toString().contains(ticket));
    }

    private void step(String expected) {
        clock += Duration.ofSeconds(1).toNanos();
        var state = rolling.command("advance", id, ticket);
        assertEquals(expected, field(state, "phase"), state.toString());
        ticket = field(state, "ticket");
    }

    @Test
    void fourSupervisedServersOneAtATimeWithAnActiveCopyBarrier() {
        start();
        for (int i = 0; i < 4; i++) {
            step("WAIT_READY");
            step("WAIT_READY");
            states[i] = "READY";
            step("WAIT_RETURN");
            step("VERIFY");
            copying = true;
            step("VERIFY");
            copying = false;
            step("VERIFY");
            step("VERIFY");
            step(i == 3 ? "DONE" : "DRAIN");
            assertEquals(3 * (i + 1), sent.size());
            assertEquals(
                    List.of(
                            "start n" + i + "@" + (10 * i + 10),
                            "restart n" + i + "@" + (10 * i + 10),
                            "resume n" + i + "@" + (10 * i + 11)),
                    sent.subList(i * 3, i * 3 + 3));
        }
        assertTrue(rolling.status().toString().contains("\"completed\":4"));
    }

    @Test
    void controlLossAndReplayedTicksCannotStartTheNextStep() {
        start();
        String used = ticket;
        step("WAIT_READY");
        states[0] = "READY";
        assertThrows(IllegalArgumentException.class, () -> rolling.command("advance", id, used));
        assertThrows(IllegalArgumentException.class, () -> rolling.command("plan", null, null));
        clock += Duration.ofSeconds(16).toNanos();
        assertEquals("PAUSED", field(rolling.status(), "phase"));
        assertThrows(IllegalArgumentException.class, () -> rolling.command("advance", id, ticket));
        assertEquals(List.of("start n0@10"), sent);
    }

    @Test
    void missingPeerSuspendsBeforeRestart() {
        start();
        step("WAIT_READY");
        states[0] = "READY";
        down = true;
        step("PAUSED");
        assertEquals(1, sent.size());
    }

    @Test
    void aSecondUnexpectedGenerationNeverStartsTheNextMember() {
        start();
        step("WAIT_READY");
        states[0] = "READY";
        step("WAIT_RETURN");
        step("VERIFY");
        generations[0]++;
        step("PAUSED");
        assertEquals(3, sent.size());
    }

    @Test
    void uncertainRestartIsNotRetriedOrResumed() {
        start();
        step("WAIT_READY");
        states[0] = "READY";
        refused = true;
        step("PAUSED");
        assertFalse(rolling.status().toString().contains("hidden operator detail"));
        assertThrows(IllegalArgumentException.class, () -> rolling.command("advance", id, ticket));
        assertEquals(2, sent.size());
    }

    @Test
    void operatorCanInterruptBeforeReintegration() {
        start();
        step("WAIT_READY");
        states[0] = "READY";
        step("WAIT_RETURN");
        assertEquals("PAUSED", field(rolling.command("pause", id, null), "phase"));
        assertThrows(IllegalArgumentException.class, () -> rolling.command("advance", id, ticket));
        assertEquals(2, sent.size());
    }

    @Test
    void longDrainSuspendsEvenIfTheBrowserStaysConnected() {
        start();
        step("WAIT_READY");
        for (int i = 1; i < 300; i++) step("WAIT_READY");
        clock += Duration.ofSeconds(1).toNanos();
        assertEquals("PAUSED", field(rolling.status(), "phase"));
        assertEquals(1, sent.size());
    }

    @Test
    void rejectAnUnsupervisedServerBeforeAnyCommand() {
        supervised = false;
        assertEquals("PAUSED", field(rolling.command("plan", null, null), "phase"));
        assertTrue(sent.isEmpty());
    }
}
