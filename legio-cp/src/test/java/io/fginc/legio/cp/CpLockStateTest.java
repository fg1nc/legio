package io.fginc.legio.cp;

import static io.fginc.legio.cp.CpStructuresProtocol.CANCEL;
import static io.fginc.legio.cp.CpStructuresProtocol.LOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.OK;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.STALE;
import static io.fginc.legio.cp.CpStructuresProtocol.UNLOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.WATCH_GRANT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.cp.CpStructuresProtocol.In;
import io.fginc.legio.cp.CpStructuresProtocol.Out;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

/** What the group answers about a lock, on state written by an earlier version. */
class CpLockStateTest {

    /** The answer to {@link CpStructuresProtocol#QUERY_LOCK}. */
    private record State(boolean locked, long fence, long session, int holds) {
        static State of(CpStructuresStateMachine machine) {
            In in = new In(machine.query(new Out(QUERY_LOCK).writeString("l").toBytes()));
            assertEquals(OK, in.readByte());
            State state = new State(in.readBoolean(), in.readLong(), in.readLong(), in.readInt());
            in.end();
            return state;
        }
    }

    /**
     * {@code structures-0.9.0.txt} was written by Legio 0.9.0: the time and the bytes of each command of
     * a log, then the snapshot after the last one. Thread 7 of session 1 holds the lock with token 4;
     * thread 8 of session 2 waits for it with sequence 1.
     */
    @Test
    void aLockAndAWaiterOfLegio090AreInspectedAndGivenUp() throws Exception {
        var replayed = new CpStructuresStateMachine();
        var restored = new CpStructuresStateMachine();
        long last = 0;
        try (var in = new BufferedReader(new InputStreamReader(
                CpLockStateTest.class.getResourceAsStream("structures-0.9.0.txt"), StandardCharsets.UTF_8))) {
            for (String line : in.lines().toList()) {
                String[] parts = line.split(" ");
                byte[] bytes = HexFormat.of().parseHex(parts[1]);
                if (parts[0].equals("snapshot")) {
                    restored.restore(bytes);
                    assertArrayEquals(bytes, restored.snapshot(), "written back as it was");
                    assertArrayEquals(bytes, replayed.snapshot(), "the log gives the same state");
                } else {
                    replayed.check(bytes);
                    replayed.apply(++last, Long.parseLong(parts[0]), bytes);
                }
            }
        }
        for (var machine : List.of(replayed, restored)) {
            assertEquals(new State(true, 4, 1, 1), State.of(machine));
            byte[] nested = CpStructuresProtocol.sessionCommand(LOCK, 1, 91, 4, 1)
                    .writeString("l")
                    .writeLong(7)
                    .writeBoolean(true)
                    .toBytes();
            machine.apply(last + 1, 10_070, nested);
            assertEquals(new State(true, 4, 1, 2), State.of(machine));

            byte[] giveUp = CpStructuresProtocol.sessionCommand(CANCEL, 2, 92, 3, 1)
                    .writeLong(1)
                    .writeByte(LOCK)
                    .writeString("l")
                    .writeLong(8)
                    .writeBoolean(true)
                    .toBytes();
            machine.apply(last + 2, 10_080, giveUp);
            byte[] watch = new Out(WATCH_GRANT).writeLong(2).writeLong(1).toBytes();
            assertEquals(STALE, machine.watch(watch)[0], "out of the queue");

            machine.apply(last + 3, 10_090, unlock(5));
            assertEquals(new State(true, 4, 1, 1), State.of(machine));
            machine.apply(last + 4, 10_100, unlock(6));
            assertEquals(new State(false, 0, 0, 0), State.of(machine), "nobody was waiting any more");
        }
        assertArrayEquals(replayed.snapshot(), restored.snapshot());
    }

    private static byte[] unlock(long sequence) {
        return CpStructuresProtocol.sessionCommand(UNLOCK, 1, 91, sequence, 1)
                .writeString("l")
                .writeLong(7)
                .toBytes();
    }
}
