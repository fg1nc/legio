package io.fginc.legio.cp;

import static io.fginc.legio.cp.CpStructuresProtocol.CANCEL;
import static io.fginc.legio.cp.CpStructuresProtocol.CLOSE_SESSION;
import static io.fginc.legio.cp.CpStructuresProtocol.EXPIRED;
import static io.fginc.legio.cp.CpStructuresProtocol.HEARTBEAT;
import static io.fginc.legio.cp.CpStructuresProtocol.OK;
import static io.fginc.legio.cp.CpStructuresProtocol.OPEN_SESSION;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LONG;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_SEMAPHORE;
import static io.fginc.legio.cp.CpStructuresProtocol.QUEUED;
import static io.fginc.legio.cp.CpStructuresProtocol.REFUSED;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_ACQUIRE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_DRAIN;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_INCREASE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_INIT;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_REDUCE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_RELEASE;
import static io.fginc.legio.cp.CpStructuresProtocol.STALE;
import static io.fginc.legio.cp.CpStructuresProtocol.WAIT;
import static io.fginc.legio.cp.CpStructuresProtocol.WATCH_GRANT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.cp.CpStructuresProtocol.In;
import io.fginc.legio.cp.CpStructuresProtocol.Out;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/** Changes of the number of permits, in the state machine alone: bounds, waiters, retries, reload. */
class CpSemaphorePermitsTest {

    private static final long TTL = 1_000;
    private static final long SECRET = 0x5EC12E7L;
    private static final int MAX = Integer.MAX_VALUE;

    private final CpStructuresStateMachine machine = new CpStructuresStateMachine();
    private final List<byte[]> log = new ArrayList<>();
    private final List<Long> times = new ArrayList<>();
    private long index;
    private long time = 10_000;
    private long sequence;

    private byte[] apply(byte[] command) {
        machine.check(command);
        log.add(command);
        times.add(time);
        return machine.apply(++index, time, command);
    }

    private long open() {
        byte[] answer = apply(new Out(OPEN_SESSION)
                .writeLong(TTL)
                .writeLong(TTL)
                .writeLong(SECRET)
                .toBytes());
        return new In(Arrays.copyOfRange(answer, 1, answer.length)).readLong();
    }

    private void endSession(long session) {
        apply(new Out(CLOSE_SESSION).writeLong(session).writeLong(SECRET).toBytes());
    }

    private static byte[] bytes(byte type, long session, long seq, Consumer<Out> fields) {
        Out out = CpStructuresProtocol.sessionCommand(type, session, SECRET, seq, 1);
        fields.accept(out);
        return out.toBytes();
    }

    private byte[] send(byte type, long session, Consumer<Out> fields) {
        return apply(bytes(type, session, ++sequence, fields));
    }

    private void init(long session, int permits) {
        assertEquals(
                OK, send(SEMAPHORE_INIT, session, out -> out.writeString("s").writeInt(permits))[0]);
    }

    private byte acquire(long session, int permits, boolean queue) {
        return send(
                SEMAPHORE_ACQUIRE,
                session,
                out -> out.writeString("s").writeInt(permits).writeBoolean(queue))[0];
    }

    private long waiting(long session, int permits) {
        assertEquals(QUEUED, acquire(session, permits, true));
        return sequence;
    }

    private byte release(long session, int permits) {
        return send(SEMAPHORE_RELEASE, session, out -> out.writeString("s").writeInt(permits))[0];
    }

    private byte increase(long session, int permits) {
        return send(SEMAPHORE_INCREASE, session, out -> out.writeString("s").writeInt(permits))[0];
    }

    private byte reduce(long session, int permits) {
        return send(SEMAPHORE_REDUCE, session, out -> out.writeString("s").writeInt(permits))[0];
    }

    private int drain(long session) {
        byte[] answer = send(SEMAPHORE_DRAIN, session, out -> out.writeString("s"));
        assertEquals(OK, answer[0]);
        assertEquals(5, answer.length);
        return CpStructuresProtocol.drained(answer);
    }

    private byte[] cancelDrain(long session, long target) {
        return send(
                CANCEL,
                session,
                out -> out.writeLong(target).writeByte(SEMAPHORE_DRAIN).writeString("s"));
    }

    private int available() {
        return available(machine);
    }

    private static int available(CpStructuresStateMachine machine) {
        byte[] answer = machine.query(new Out(QUERY_SEMAPHORE).writeString("s").toBytes());
        return new In(Arrays.copyOfRange(answer, 1, answer.length)).readInt();
    }

    private static byte[] watch(CpStructuresStateMachine machine, long session, long seq) {
        return machine.watch(
                new Out(WATCH_GRANT).writeLong(session).writeLong(seq).toBytes());
    }

    private void assertWaits(long session, long seq) {
        assertNull(watch(machine, session, seq), "still waits");
    }

    private void assertGranted(long session, long seq) {
        byte[] answer = watch(machine, session, seq);
        assertNotNull(answer, "still waits");
        assertEquals(OK, answer[0]);
    }

    @Test
    void anIncreaseServesTheWaitersThatCanNowGoInTheirTurn() {
        long a = open();
        long b = open();
        long c = open();
        long d = open();
        init(a, 1);
        assertEquals(OK, acquire(a, 1, false));
        long first = waiting(b, 2);
        long second = waiting(c, 1);
        long third = waiting(d, 2);

        assertEquals(OK, increase(a, 1));
        assertWaits(b, first);
        assertWaits(c, second);
        assertEquals(1, available(), "kept for the first waiter, which wants two");

        long entries = index;
        assertEquals(OK, increase(a, 2));
        assertEquals(entries + 1, index, "the entry of the increase grants them");
        assertGranted(b, first);
        assertGranted(c, second);
        assertWaits(d, third);
        assertEquals(0, available());
    }

    @Test
    void aReductionBelowTheHeldPermitsTakesNoneBackAndHoldsTheNextGrants() {
        long a = open();
        long b = open();
        init(a, 5);
        assertEquals(OK, acquire(a, 4, false));
        assertEquals(OK, reduce(b, 3));
        assertEquals(-2, available(), "a keeps its four: two too many");

        assertEquals(WAIT, acquire(b, 1, false));
        assertEquals(0, drain(b), "nothing free to drain, and never fewer than 0");
        long waits = waiting(b, 1);
        assertEquals(OK, release(a, 2));
        assertEquals(0, available());
        assertWaits(b, waits);
        assertEquals(OK, release(a, 1));
        assertGranted(b, waits);
        assertEquals(0, available());

        assertEquals(REFUSED, release(a, 2), "a holds one left");
        assertEquals(OK, release(a, 1));
        assertEquals(OK, release(b, 1));
        assertEquals(2, available(), "the new total");
    }

    @Test
    void aWaiterForMoreThanTheTotalKeepsItsPlaceUntilAnIncrease() {
        long a = open();
        long b = open();
        init(a, 3);
        assertEquals(OK, acquire(a, 1, false));
        long waits = waiting(b, 3);
        assertEquals(OK, reduce(a, 2));
        assertEquals(OK, release(a, 1));
        assertEquals(1, available());
        assertWaits(b, waits);
        assertEquals(OK, increase(a, 2));
        assertGranted(b, waits);
    }

    @Test
    void theTotalStaysBetweenZeroAndTheGreatestInt() {
        long a = open();
        assertEquals(REFUSED, increase(a, 1), "before the init");
        assertEquals(REFUSED, reduce(a, 0), "before the init");
        assertEquals(0, drain(a), "before the init");
        init(a, 4);
        assertEquals(OK, acquire(a, 3, false));

        assertEquals(REFUSED, reduce(a, 5));
        assertEquals(REFUSED, reduce(a, -1));
        assertEquals(REFUSED, reduce(a, MAX));
        assertEquals(REFUSED, reduce(a, Integer.MIN_VALUE));
        assertEquals(REFUSED, increase(a, -1));
        assertEquals(REFUSED, increase(a, Integer.MIN_VALUE));
        assertEquals(REFUSED, increase(a, MAX - 3), "the three held count too");
        assertEquals(1, available(), "a refused change changes nothing");

        assertEquals(OK, increase(a, 0));
        assertEquals(OK, reduce(a, 0));
        assertEquals(1, available());
        assertEquals(OK, increase(a, MAX - 4));
        assertEquals(MAX - 3, available());
        assertEquals(REFUSED, increase(a, 1));
        assertEquals(MAX - 3, drain(a));
        assertEquals(OK, reduce(a, MAX));
        assertEquals(-MAX, available());
        assertEquals(OK, increase(a, MAX));
        assertEquals(0, available());
        assertEquals(OK, release(a, MAX));
        assertEquals(MAX, available());
        assertEquals(OK, reduce(a, MAX));
        assertEquals(0, available());
        assertEquals(REFUSED, reduce(a, 1));
    }

    @Test
    void aDrainTakesWhatIsFreeForItsSessionAndPassesNoWaiter() {
        long a = open();
        long b = open();
        init(a, 5);
        assertEquals(OK, acquire(a, 2, false));
        long waits = waiting(b, 4);
        assertEquals(3, available());
        assertEquals(0, drain(a), "the free permits are kept for b");
        assertEquals(OK, release(a, 1));
        assertGranted(b, waits);
        assertEquals(OK, release(b, 4));

        assertEquals(4, drain(b));
        assertEquals(0, drain(a));
        assertEquals(REFUSED, release(a, 2));
        endSession(b);
        assertEquals(4, available(), "b's session ended: what it drained is free again");
    }

    @Test
    void aSessionThatExpiresGivesBackWhatItHoldsIntoTheReducedTotal() {
        long a = open();
        long b = open();
        init(a, 3);
        assertEquals(3, drain(a));
        assertEquals(OK, reduce(b, 2));
        long waits = waiting(b, 1);
        assertEquals(-2, available());
        long elapsed = 0;
        while (elapsed <= TTL) { // a stays silent, b renews
            time += TTL / 4;
            elapsed += TTL / 4;
            apply(new Out(HEARTBEAT).writeLong(b).writeLong(SECRET).toBytes());
        }
        assertFalse(machine.alive(a));
        assertGranted(b, waits);
        assertEquals(0, available());
        assertEquals(OK, release(b, 1));
        assertEquals(1, available(), "three minus two, not three");
    }

    @Test
    void eachChangeSentAgainAppliesOnce() {
        long a = open();
        long b = open();
        init(a, 5);
        byte[] drain = bytes(SEMAPHORE_DRAIN, a, ++sequence, out -> out.writeString("s"));
        byte[] answer = apply(drain);
        assertEquals(5, CpStructuresProtocol.drained(answer));
        assertEquals(OK, increase(b, 1));
        assertArrayEquals(answer, apply(drain), "the first answer, though one more is free now");
        assertEquals(1, available());

        byte[] increase = bytes(
                SEMAPHORE_INCREASE, a, ++sequence, out -> out.writeString("s").writeInt(4));
        byte[] reduce = bytes(
                SEMAPHORE_REDUCE, a, ++sequence, out -> out.writeString("s").writeInt(2));
        for (byte[] command : List.of(increase, increase, reduce, reduce, increase)) {
            assertEquals(OK, apply(command)[0]);
        }
        assertEquals(3, available());

        endSession(a);
        assertEquals(8, available());
        assertEquals(EXPIRED, apply(drain)[0], "what it took was freed with its session");
        assertEquals(OK, apply(increase)[0], "applied before the session ended, and only then");
        assertEquals(8, available());
    }

    @Test
    void aCancelledDrainGivesBackAsManyPermitsAsItTook() {
        long a = open();
        init(a, 3);
        assertEquals(OK, acquire(a, 1, false));
        assertEquals(2, drain(a));
        long drained = sequence;
        assertTrue(cancelDrain(a, drained)[1] != 0, "undone");
        assertEquals(2, available());
        assertEquals(0, cancelDrain(a, drained)[1], "only once");
        assertEquals(2, available());
        assertEquals(OK, release(a, 1), "the acquire is not undone");

        long late = sequence + 5;
        assertEquals(0, cancelDrain(a, late)[1], "not applied yet");
        byte[] arrives = apply(bytes(SEMAPHORE_DRAIN, a, late, out -> out.writeString("s")));
        assertEquals(STALE, arrives[0]);
        assertEquals(3, available());
        sequence = late;

        assertEquals(OK, increase(a, 1));
        assertEquals(0, cancelDrain(a, sequence)[1], "the target took nothing");
        assertEquals(4, available());
    }

    @Test
    void checkAcceptsTheNewCommandsOnlyWhole() {
        long a = open();
        for (byte[] command : List.of(
                bytes(SEMAPHORE_DRAIN, a, 1, out -> out.writeString("s")),
                bytes(SEMAPHORE_INCREASE, a, 2, out -> out.writeString("s").writeInt(1)),
                bytes(SEMAPHORE_REDUCE, a, 3, out -> out.writeString("s").writeInt(1)),
                bytes(
                        CANCEL,
                        a,
                        4,
                        out -> out.writeLong(1).writeByte(SEMAPHORE_DRAIN).writeString("s")))) {
            machine.check(command);
            for (int length = 0; length < command.length; length++) {
                byte[] cut = Arrays.copyOf(command, length);
                assertThrows(RuntimeException.class, () -> machine.check(cut), "type " + command[0]);
            }
            byte[] longer = Arrays.copyOf(command, command.length + 1);
            assertThrows(IllegalArgumentException.class, () -> machine.check(longer));
            apply(command);
        }
        byte[] cancelOfAnIncrease = bytes(
                CANCEL,
                a,
                5,
                out -> out.writeLong(2)
                        .writeByte(SEMAPHORE_INCREASE)
                        .writeString("s")
                        .writeInt(1));
        assertThrows(IllegalArgumentException.class, () -> machine.check(cancelOfAnIncrease));
    }

    /** A demand that waits: its session, its sequence, its permits. */
    private record Demand(long session, long sequence, int permits) {}

    @Test
    void noPermitIsLostOrGivenTwiceWhateverTheOrder() {
        for (int seed = 0; seed < 40; seed++) {
            noPermitIsLostOrGivenTwice(new Random(seed), "seed " + seed);
        }
    }

    /**
     * Random operations of sessions that open and end, against a count kept by the test from the answers
     * alone. At random points a copy is rebuilt from a snapshot, and at the end one from the log.
     */
    private void noPermitIsLostOrGivenTwice(Random random, String seed) {
        var machine = new CpStructuresStateMachine();
        var copy = new CpStructuresStateMachine();
        List<byte[]> commands = new ArrayList<>();
        Map<Long, Integer> held = new HashMap<>();
        List<Demand> waiting = new ArrayList<>();
        long total = 0;
        boolean ready = false;
        long at = 0;
        for (int step = 0; step < 400; step++) {
            int pick = random.nextInt(12);
            int permits = random.nextInt(5);
            long seq = step + 1;
            List<Long> sessions = List.copyOf(held.keySet());
            long session = sessions.isEmpty() ? 0 : sessions.get(random.nextInt(sessions.size()));
            byte type;
            byte[] command;
            if (session == 0 || pick == 0 && sessions.size() < 5) {
                type = OPEN_SESSION;
                command = new Out(type)
                        .writeLong(TTL)
                        .writeLong(TTL)
                        .writeLong(SECRET)
                        .toBytes();
            } else if (pick == 1) {
                type = CLOSE_SESSION;
                command = new Out(type).writeLong(session).writeLong(SECRET).toBytes();
            } else {
                type = switch (pick) {
                    case 2 -> SEMAPHORE_INIT;
                    case 3, 4 -> SEMAPHORE_INCREASE;
                    case 5, 6 -> SEMAPHORE_REDUCE;
                    case 7 -> SEMAPHORE_DRAIN;
                    case 8, 9 -> SEMAPHORE_RELEASE;
                    default -> SEMAPHORE_ACQUIRE;
                };
                command = bytes(type, session, seq, out -> {
                    out.writeString("s");
                    if (type != SEMAPHORE_DRAIN) {
                        out.writeInt(permits);
                    }
                    if (type == SEMAPHORE_ACQUIRE) {
                        out.writeBoolean(true);
                    }
                });
            }
            at++;
            commands.add(command);
            byte[] answer = machine.apply(at, 0, command);
            assertArrayEquals(answer, copy.apply(at, 0, command), seed);
            boolean ok = answer[0] == OK;
            int taken = 0;
            switch (type) {
                case OPEN_SESSION -> held.put(at, 0);
                case CLOSE_SESSION -> {
                    held.remove(session);
                    waiting.removeIf(demand -> demand.session() == session);
                }
                case SEMAPHORE_INIT -> {
                    if (!ready) {
                        total = permits;
                        ready = true;
                    }
                }
                case SEMAPHORE_INCREASE -> {
                    assertEquals(ready, ok, seed);
                    total += ok ? permits : 0;
                }
                case SEMAPHORE_REDUCE -> {
                    assertEquals(ready && permits <= total, ok, seed);
                    total -= ok ? permits : 0;
                }
                case SEMAPHORE_DRAIN -> {
                    taken = CpStructuresProtocol.drained(answer);
                    held.merge(session, taken, Integer::sum);
                }
                case SEMAPHORE_RELEASE -> {
                    assertEquals(permits > 0 && permits <= held.get(session), ok, seed);
                    held.merge(session, ok ? -permits : 0, Integer::sum);
                }
                default -> {
                    if (ok) {
                        taken = permits;
                        held.merge(session, permits, Integer::sum);
                    } else if (answer[0] == QUEUED) {
                        waiting.add(new Demand(session, seq, permits));
                    }
                }
            }
            boolean passed = false;
            for (Demand demand : List.copyOf(waiting)) {
                if (watch(machine, demand.session(), demand.sequence()) == null) {
                    passed = true;
                    continue;
                }
                assertFalse(passed, seed + ": a demand passed an earlier one");
                waiting.remove(demand);
                taken += demand.permits();
                held.merge(demand.session(), demand.permits(), Integer::sum);
            }
            long inUse = held.values().stream().mapToLong(n -> n).sum();
            assertEquals(total - inUse, available(machine), seed + ", step " + step);
            assertTrue(taken == 0 || inUse <= total, seed + ": a grant beyond the total");
            assertTrue(
                    waiting.isEmpty() || available(machine) < waiting.getFirst().permits(),
                    seed + ": the first demand waits though it could go");
            if (random.nextInt(20) == 0) {
                byte[] snapshot = machine.captureSnapshot().get();
                copy = new CpStructuresStateMachine();
                copy.restore(snapshot);
                assertArrayEquals(snapshot, copy.snapshot(), seed);
            }
        }
        var replayed = new CpStructuresStateMachine();
        for (int i = 0; i < commands.size(); i++) {
            replayed.apply(i + 1, 0, commands.get(i));
        }
        assertArrayEquals(machine.snapshot(), replayed.snapshot(), seed);
        assertArrayEquals(machine.snapshot(), copy.snapshot(), seed);
        for (long session : List.copyOf(held.keySet())) {
            machine.apply(
                    ++at,
                    0,
                    new Out(CLOSE_SESSION).writeLong(session).writeLong(SECRET).toBytes());
        }
        assertEquals(total, available(machine), seed + ": every permit is back once every session ended");
    }

    @Test
    void replayAndSnapshotGiveTheSameReducedState() {
        long a = open();
        long b = open();
        init(a, 3);
        assertEquals(3, drain(a));
        assertEquals(OK, reduce(b, 2));
        waiting(b, 1);

        var restored = new CpStructuresStateMachine();
        restored.restore(machine.snapshot());
        var replayed = new CpStructuresStateMachine();
        for (int i = 0; i < log.size(); i++) {
            replayed.apply(i + 1, times.get(i), log.get(i));
        }
        byte[] release = bytes(
                SEMAPHORE_RELEASE, a, ++sequence, out -> out.writeString("s").writeInt(3));
        machine.apply(++index, time, release);
        for (var other : List.of(restored, replayed)) {
            assertEquals(-2, available(other));
            assertEquals(OK, other.apply(index, time, release)[0]);
            assertArrayEquals(machine.snapshot(), other.snapshot());
        }
        assertEquals(0, available());
    }

    /**
     * {@code structures-0.9.0.txt} was written by Legio 0.9.0: the time and the bytes of each command of
     * a log, then the snapshot after the last one. Session 1 holds two of three permits and the lock,
     * session 2 waits for both, the counter is at 5.
     */
    @Test
    void aLogAndASnapshotOfLegio090StillLoad() throws Exception {
        var replayed = new CpStructuresStateMachine();
        var restored = new CpStructuresStateMachine();
        long last = 0;
        try (var in = new BufferedReader(new InputStreamReader(
                CpSemaphorePermitsTest.class.getResourceAsStream("structures-0.9.0.txt"), StandardCharsets.UTF_8))) {
            for (String line : in.lines().toList()) {
                String[] parts = line.split(" ");
                byte[] bytes = HexFormat.of().parseHex(parts[1]);
                if (!parts[0].equals("snapshot")) {
                    replayed.check(bytes);
                    replayed.apply(++last, Long.parseLong(parts[0]), bytes);
                    continue;
                }
                restored.restore(bytes);
                assertArrayEquals(bytes, restored.snapshot(), "written back as it was");
                assertArrayEquals(bytes, replayed.snapshot(), "the log gives the same state");
            }
        }
        for (var machine : List.of(replayed, restored)) {
            assertEquals(1, available(machine));
            assertNull(watch(machine, 2, 2));
            byte[] increase = CpStructuresProtocol.sessionCommand(SEMAPHORE_INCREASE, 1, 91, 4, 1)
                    .writeString("s")
                    .writeInt(1)
                    .toBytes();
            assertEquals(OK, machine.apply(last + 1, 10_070, increase)[0]);
            assertEquals(OK, watch(machine, 2, 2)[0], "the demand that waited since 0.9.0 is served");
            byte[] reduce = CpStructuresProtocol.sessionCommand(SEMAPHORE_REDUCE, 1, 91, 5, 1)
                    .writeString("s")
                    .writeInt(4)
                    .toBytes();
            assertEquals(OK, machine.apply(last + 2, 10_080, reduce)[0]);
            assertEquals(-4, available(machine));
            assertEquals(5, machine.query(new Out(QUERY_LONG).writeString("n").toBytes())[8]);
        }
        assertArrayEquals(replayed.snapshot(), restored.snapshot());
    }
}
