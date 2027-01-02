package io.fginc.legio.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.Member;
import java.util.List;
import org.junit.jupiter.api.Test;

class RaftLogTest {

    static final Peer A = peer("a", 5701);
    static final Peer B = peer("b", 5702);
    static final Peer C = peer("c", 5703);
    static final Peer D = peer("d", 5704);

    static Peer peer(String id, int port) {
        return new Peer(id, new Member("uuid-" + id, "127.0.0.1", port, false));
    }

    static LogEntry command(long term, int size) {
        return new LogEntry(term, 0, LogEntry.COMMAND, new byte[size]);
    }

    @Test
    void theEmptyLogHasTheInitialMembers() {
        RaftLog log = new RaftLog(List.of(A, B, C));
        assertEquals(0, log.lastIndex());
        assertEquals(0, log.lastTerm());
        assertEquals(0, log.termAt(0));
        assertEquals(-1, log.termAt(1));
        assertEquals(List.of(A, B, C), log.peers());
        assertEquals(0, log.configIndex());
    }

    @Test
    void aConfigurationTakesEffectWhenAppendedAndGoesWithItsTruncation() {
        RaftLog log = new RaftLog(List.of(A, B, C));
        log.append(command(1, 10));
        log.append(LogEntry.config(1, 0, List.of(A, B)));
        assertEquals(List.of(A, B), log.peers());
        assertEquals(2, log.configIndex());
        assertEquals(List.of(A, B, C), log.peersAt(1));
        assertEquals(List.of(A, B), log.peersAt(2));

        log.truncateFrom(2);
        assertEquals(1, log.lastIndex());
        assertEquals(List.of(A, B, C), log.peers());
        assertEquals(0, log.configIndex());
    }

    @Test
    void aSliceStaysUnderItsBudgetButHoldsAtLeastOneEntry() {
        RaftLog log = new RaftLog(List.of(A, B, C));
        for (int i = 0; i < 5; i++) {
            log.append(command(1, 100));
        }
        int one = log.get(1).size();
        assertEquals(2, log.slice(1, 2 * one + one / 2).size());
        assertEquals(1, log.slice(1, 1).size());
        assertEquals(5, log.slice(1, Integer.MAX_VALUE).size());
        assertEquals(List.of(), log.slice(6, Integer.MAX_VALUE));
    }

    @Test
    void aCatchUpWindowRespectsBothBudgetsAndTheExistingBase() {
        RaftLog log = new RaftLog(List.of(A, B, C));
        for (int i = 0; i < 5; i++) log.append(command(1, 100));
        int one = log.get(1).size();
        assertEquals(3, log.retainedBase(4, 1, 3 * one));
        assertEquals(2, log.retainedBase(4, 3, 2 * one));
        assertEquals(4, log.retainedBase(4, 3, one - 1));
        log.compact(3, 1, 0, log.peersAt(3));
        assertEquals(3, log.retainedBase(4, 3, 3 * one));
    }

    @Test
    void compactionKeepsTheEntriesAfterTheSnapshotAndTheirConfigurations() {
        RaftLog log = new RaftLog(List.of(A, B, C));
        log.append(command(1, 1));
        log.append(LogEntry.config(1, 0, List.of(A, B)));
        log.append(command(2, 1));
        log.append(LogEntry.config(2, 0, List.of(A, B, D)));
        log.append(command(2, 1));

        log.compact(3, 2, 30, log.peersAt(3));
        assertEquals(3, log.snapshotIndex());
        assertEquals(2, log.snapshotTerm());
        assertEquals(30, log.snapshotTime());
        assertEquals(List.of(A, B), log.snapshotPeers());
        assertEquals(5, log.lastIndex());
        assertEquals(-1, log.termAt(2));
        assertEquals(2, log.termAt(3));
        assertEquals(List.of(A, B, D), log.peers());
        assertEquals(4, log.configIndex());
        assertEquals(2, log.after(0).size());
    }

    @Test
    void aSnapshotThatTheLogDoesNotMatchReplacesTheWholeLog() {
        RaftLog log = new RaftLog(List.of(A, B, C));
        log.append(command(1, 1));
        log.append(LogEntry.config(1, 0, List.of(A, B)));

        log.compact(7, 3, 70, List.of(A, B, D));
        assertEquals(7, log.lastIndex());
        assertEquals(3, log.lastTerm());
        assertEquals(70, log.lastTime());
        assertEquals(List.of(A, B, D), log.peers());
        assertEquals(7, log.configIndex());
        assertEquals(List.of(), log.after(0));
    }

    @Test
    void aConfigurationThatCannotBeReadIsNotAppended() {
        RaftLog log = new RaftLog(List.of(A, B, C));
        log.append(command(1, 10));
        LogEntry unreadable = new LogEntry(1, 0, LogEntry.CONFIG, new byte[] {0, 0});
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> log.append(unreadable));
        assertEquals(1, log.lastIndex(), "the log is as it was");
        assertEquals(List.of(A, B, C), log.peers());
        log.append(command(1, 10));
        assertEquals(2, log.lastIndex());
    }
}
