package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.CpSnapshot;
import io.fginc.legio.Member;
import java.util.List;
import org.junit.jupiter.api.Test;

class CpMonitorTest {
    private static final Member A = new Member("a", "localhost", 5701, false);
    private static final Member B = new Member("b", "localhost", 5702, false);
    private static final Member C = new Member("c", "localhost", 5703, false);
    private final IncidentHistory history = new IncidentHistory(new Observatory(), true);

    private static CpSnapshot.Sample source(Member member, String role, long term, Member leader) {
        var info = new CpGroupInfo("cp-structures", role, term, leader, List.of(A, B, C), 25, 24, 1);
        var group = new CpSnapshot.Group(
                info,
                info.leading() ? CpSnapshot.Contact.RECENT : CpSnapshot.Contact.UNKNOWN,
                info.leading() ? 1 : -1,
                info.leading() ? List.of(new CpSnapshot.HeldLock("orders", 1, 2)) : List.of());
        return new CpSnapshot.Sample(member.uuid(), 1, List.of(group));
    }

    @Test
    void highestTermWinsAndMissingTelemetryDoesNotInventALeaderLoss() {
        var old = source(A, "LEADER", 1, A);
        history.recordCp(new CpSnapshot(3, List.of(old, source(C, "FOLLOWER", 1, A))), 10);
        assertTrue(history.cpSnapshot(10).contains("\"waiting\":2"));
        assertTrue(history.cpSnapshot(10).contains("\"received\":2"));
        history.recordCp(new CpSnapshot(3, List.of()), 20);
        assertFalse(history.cpSnapshot(20).contains("orders"));
        history.recordCp(null, 30);
        assertTrue(history.cpSnapshot(30).contains("\"data\":null"));
        history.recordCp(new CpSnapshot(3, List.of(source(C, "FAILED", 1, null))), 40);
        assertTrue(history.cpSnapshot(40).contains("\"observed\":false"));
        assertFalse(history.snapshot().contains("Raft ·"));
        history.recordCp(new CpSnapshot(3, List.of(old, source(B, "CANDIDATE", 2, null))), 50);
        String election = history.cpSnapshot(50);
        assertTrue(election.contains("\"observed\":true,\"term\":2,\"leader\":null"));
        assertFalse(election.contains("orders"));
        assertTrue(election.contains("\"contact\":\"UNKNOWN\""));
        history.recordCp(new CpSnapshot(3, List.of(source(B, "LEADER", 2, B))), 60);
        assertTrue(history.snapshot().contains("Raft · Mandat"));
        assertTrue(history.snapshot().contains("aucun leader observé → b"));
        assertFalse(history.snapshot().contains("orders"));
        assertTrue(history.cpSnapshot(20000).contains("\"data\":null"));
        history.gap(70);
        assertTrue(history.cpSnapshot(71).contains("\"data\":null"));
    }
}
