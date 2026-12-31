package io.fginc.legio.cp;

import static io.fginc.legio.cp.CpStructuresProtocol.LATCH_COUNT_DOWN;
import static io.fginc.legio.cp.CpStructuresProtocol.LATCH_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.OK;
import static io.fginc.legio.cp.CpStructuresProtocol.OPEN_SESSION;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LATCH;
import static io.fginc.legio.cp.CpStructuresProtocol.REFERENCE_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.REFUSED;
import static io.fginc.legio.cp.CpStructuresProtocol.STALE;
import static io.fginc.legio.cp.CpStructuresProtocol.WATCH_LATCH;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.cp.CpStructuresProtocol.In;
import io.fginc.legio.cp.CpStructuresProtocol.Out;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

/** The latches of the state machine alone: rounds, late and repeated commands, snapshots. */
class CpLatchStateTest {
    private static final long SECRET = 0x5EC12E7L;
    private static final long TTL = 1_000;

    private CpStructuresStateMachine machine = new CpStructuresStateMachine();
    private long index;
    private long time = 10_000;
    private long sequence;

    private byte[] apply(byte[] command) {
        machine.check(command);
        return machine.apply(++index, time, command);
    }

    private long open() {
        byte[] answer = apply(new Out(OPEN_SESSION)
                .writeLong(TTL)
                .writeLong(TTL)
                .writeLong(SECRET)
                .toBytes());
        return payload(answer).readLong();
    }

    private static In payload(byte[] answer) {
        In in = new In(answer);
        assertEquals(OK, in.readByte());
        return in;
    }

    private static byte[] set(long session, long sequence, long floor, int count) {
        return CpStructuresProtocol.sessionCommand(LATCH_SET, session, SECRET, sequence, floor)
                .writeString("l")
                .writeInt(count)
                .toBytes();
    }

    private static byte[] countDown(long session, long sequence, long floor, long round) {
        return CpStructuresProtocol.sessionCommand(LATCH_COUNT_DOWN, session, SECRET, sequence, floor)
                .writeString("l")
                .writeLong(round)
                .toBytes();
    }

    private boolean set(long session, int count) {
        return payload(apply(set(session, ++sequence, sequence, count))).readBoolean();
    }

    private void countDown(long session, long round) {
        assertArrayEquals(new byte[] {OK}, apply(countDown(session, ++sequence, sequence, round)));
    }

    private record Round(long number, int count) {}

    private Round latch() {
        In in = payload(machine.query(new Out(QUERY_LATCH).writeString("l").toBytes()));
        Round round = new Round(in.readLong(), in.readInt());
        in.end();
        return round;
    }

    private boolean over(long round) {
        byte[] answer = machine.watch(
                new Out(WATCH_LATCH).writeString("l").writeLong(round).toBytes());
        if (answer == null) {
            return false;
        }
        assertArrayEquals(new byte[] {OK}, answer);
        return true;
    }

    @Test
    void theCountIsSetOnlyFromZeroAndNeverGoesBelow() {
        long a = open();
        assertEquals(new Round(0, 0), latch());
        assertTrue(set(a, 2));
        long round = index;
        assertEquals(new Round(round, 2), latch(), "the round is the index of the command that opened it");
        assertFalse(set(a, 5));
        assertEquals(new Round(round, 2), latch());
        countDown(a, round);
        assertFalse(set(a, 5), "not at zero yet");
        assertEquals(new Round(round, 1), latch());
        assertFalse(over(round));
        countDown(a, round);
        assertEquals(new Round(0, 0), latch());
        assertTrue(over(round));
        countDown(a, round);
        assertEquals(new Round(0, 0), latch());
        assertTrue(set(a, 1), "at zero, another round can open");
    }

    @Test
    void aRoundIsOverForItsWaitersEvenWhenTheNextOneIsOpenAndALateCountDownDoesNotCountInIt() {
        long a = open();
        set(a, 1);
        long first = index;
        countDown(a, first);
        assertTrue(set(a, 1));
        long second = index;
        assertTrue(over(first));
        assertFalse(over(second));
        countDown(a, first);
        assertEquals(new Round(second, 1), latch());
        countDown(a, second);
        assertTrue(over(second));
    }

    @Test
    void aCountBelowOneIsRefusedByTheGroupToo() {
        long a = open();
        for (int count : new int[] {0, -1, Integer.MIN_VALUE}) {
            assertArrayEquals(new byte[] {REFUSED}, apply(set(a, ++sequence, sequence, count)));
        }
        assertEquals(new Round(0, 0), latch());
        assertTrue(set(a, Integer.MAX_VALUE));
        assertEquals(Integer.MAX_VALUE, latch().count());
    }

    /** The answers are remembered with the session, across a snapshot too. */
    @Test
    void aCommandSentAgainCountsOnceAndGetsItsFirstAnswer() {
        long a = open();
        byte[] opens = set(a, 1, 1, 3);
        assertTrue(payload(apply(opens)).readBoolean());
        long round = index;
        assertTrue(payload(apply(opens)).readBoolean(), "never refused because of its own first attempt");
        byte[] counts = countDown(a, 2, 1, round);
        apply(counts);
        machine = restored();
        apply(counts);
        apply(counts);
        assertEquals(new Round(round, 2), latch());

        apply(countDown(a, 3, 3, round)); // its floor says that the command 2 was answered
        assertArrayEquals(new byte[] {STALE}, apply(counts), "a copy that comes even later");
        assertEquals(new Round(round, 1), latch());
    }

    @Test
    void theCountSurvivesTheSessionsThatChangedIt() {
        long a = open();
        set(a, 3);
        long round = index;
        countDown(a, round);
        for (int i = 0; i < 4; i++) {
            time += TTL / 2 - 1;
            open(); // the group goes on, so that a silent session expires
        }
        assertFalse(machine.alive(a));
        assertEquals(new Round(round, 2), latch());
    }

    private CpStructuresStateMachine restored() {
        CpStructuresStateMachine copy = new CpStructuresStateMachine();
        copy.restore(machine.snapshot());
        assertArrayEquals(machine.snapshot(), copy.snapshot());
        return copy;
    }

    @Test
    void openRoundsAreInTheSnapshotAndAnEndedOneLeavesNothing() {
        long a = open();
        byte[] before = machine.snapshot();
        assertEquals(1, before[0]);
        set(a, 2);
        long round = index;
        var captured = machine.captureSnapshot();
        byte[] expected = machine.snapshot();
        assertEquals(3, expected[0]);
        machine = restored();
        assertEquals(new Round(round, 2), latch());
        countDown(a, round);
        countDown(a, round);
        assertTrue(over(round));
        assertEquals(1, machine.snapshot()[0], "readable by a member that does not know latches");

        // a member restored over an older state forgets the latches of that state
        var reused = new CpStructuresStateMachine();
        reused.restore(expected);
        reused.restore(before);
        assertArrayEquals(before, reused.snapshot());
        assertArrayEquals(expected, captured.get(), "a frozen state does not follow the live one");
    }

    @Test
    void latchesAndReferencesShareASnapshot() {
        long a = open();
        set(a, 2);
        long round = index;
        apply(CpStructuresProtocol.sessionCommand(REFERENCE_SET, a, SECRET, ++sequence, sequence)
                .writeString("r")
                .writeNullable(new byte[] {7})
                .writeBoolean(false)
                .toBytes());
        machine = restored();
        assertEquals(3, machine.snapshot()[0]);
        assertEquals(new Round(round, 2), latch());
        countDown(a, round);
        countDown(a, round);
        assertEquals(2, machine.snapshot()[0], "the version that has references only");
        byte[] unknown = machine.snapshot();
        unknown[0] = 4;
        assertThrows(IllegalArgumentException.class, () -> machine.restore(unknown));
    }

    /**
     * {@code structures-0.9.0.txt} was written by Legio 0.9.0: the time and the bytes of each command of
     * a log, then the snapshot after the last one.
     */
    @Test
    void aStateOfLegio090LoadsAndTakesLatches() throws Exception {
        var replayed = new CpStructuresStateMachine();
        var restored = new CpStructuresStateMachine();
        long last = 0;
        try (var in = new BufferedReader(new InputStreamReader(
                CpLatchStateTest.class.getResourceAsStream("structures-0.9.0.txt"), StandardCharsets.UTF_8))) {
            for (String line : in.lines().toList()) {
                String[] parts = line.split(" ");
                byte[] bytes = HexFormat.of().parseHex(parts[1]);
                if (parts[0].equals("snapshot")) {
                    restored.restore(bytes);
                    assertArrayEquals(bytes, restored.snapshot(), "written back as it was");
                } else {
                    replayed.check(bytes);
                    replayed.apply(++last, Long.parseLong(parts[0]), bytes);
                }
            }
        }
        for (var state : new CpStructuresStateMachine[] {replayed, restored}) {
            machine = state;
            index = last;
            time = 10_070;
            sequence = 0;
            long a = open();
            assertTrue(set(a, 1));
            assertEquals(1, latch().count());
            countDown(a, index);
            assertEquals(0, latch().count());
        }
        assertArrayEquals(replayed.snapshot(), restored.snapshot());
    }
}
