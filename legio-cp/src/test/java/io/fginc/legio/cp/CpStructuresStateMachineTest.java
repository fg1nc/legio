package io.fginc.legio.cp;

import static io.fginc.legio.cp.CpStructuresProtocol.CANCEL;
import static io.fginc.legio.cp.CpStructuresProtocol.CLOSE_SESSION;
import static io.fginc.legio.cp.CpStructuresProtocol.DESTROY;
import static io.fginc.legio.cp.CpStructuresProtocol.EXPIRED;
import static io.fginc.legio.cp.CpStructuresProtocol.HEARTBEAT;
import static io.fginc.legio.cp.CpStructuresProtocol.LATCH_COUNT_DOWN;
import static io.fginc.legio.cp.CpStructuresProtocol.LATCH_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.LOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.LONG_ADD;
import static io.fginc.legio.cp.CpStructuresProtocol.LONG_CAS;
import static io.fginc.legio.cp.CpStructuresProtocol.LONG_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.OK;
import static io.fginc.legio.cp.CpStructuresProtocol.OPEN_SESSION;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LATCH;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LONG;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_MEASURES;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_OBJECTS;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_REFERENCE;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_SEMAPHORE;
import static io.fginc.legio.cp.CpStructuresProtocol.QUEUED;
import static io.fginc.legio.cp.CpStructuresProtocol.REFERENCE_CAS;
import static io.fginc.legio.cp.CpStructuresProtocol.REFERENCE_MAX;
import static io.fginc.legio.cp.CpStructuresProtocol.REFERENCE_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.REFUSED;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_ACQUIRE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_DRAIN;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_INCREASE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_INIT;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_REDUCE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_RELEASE;
import static io.fginc.legio.cp.CpStructuresProtocol.STALE;
import static io.fginc.legio.cp.CpStructuresProtocol.UNLOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.WAIT;
import static io.fginc.legio.cp.CpStructuresProtocol.WATCH_GRANT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.cp.CpStructuresProtocol.In;
import io.fginc.legio.cp.CpStructuresProtocol.Kind;
import io.fginc.legio.cp.CpStructuresProtocol.Out;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** The state machine of the CP structures alone: pure, deterministic, driven by index and time. */
class CpStructuresStateMachineTest {

    private static final long TTL = 1_000;
    private static final long SECRET = 0x5EC12E7L;

    private final CpStructuresStateMachine machine = new CpStructuresStateMachine();
    private long index;
    private long time = 10_000;
    private final List<byte[]> log = new ArrayList<>();
    private final List<Long> times = new ArrayList<>();
    private long sequence;

    private byte[] apply(byte[] command) {
        log.add(command);
        times.add(time);
        return machine.apply(++index, time, command);
    }

    private long open() {
        return payload(apply(new Out(OPEN_SESSION)
                        .writeLong(TTL)
                        .writeLong(TTL)
                        .writeLong(SECRET)
                        .toBytes()))
                .readLong();
    }

    private byte[] lock(long session, String name, long thread) {
        return command(
                LOCK,
                session,
                ++sequence,
                out -> out.writeString(name).writeLong(thread).writeBoolean(false));
    }

    private byte[] unlock(long session, String name, long thread) {
        return command(UNLOCK, session, ++sequence, out -> out.writeString(name).writeLong(thread));
    }

    private byte[] command(byte type, long session, long seq, java.util.function.Consumer<Out> fields) {
        return command(type, session, seq, seq, fields);
    }

    private byte[] command(byte type, long session, long seq, long floor, java.util.function.Consumer<Out> fields) {
        Out out = CpStructuresProtocol.sessionCommand(type, session, SECRET, seq, floor);
        fields.accept(out);
        return apply(out.toBytes());
    }

    private static In payload(byte[] answer) {
        In in = new In(answer);
        assertEquals(OK, in.readByte(), "status");
        return in;
    }

    private static long fence(byte[] answer) {
        return payload(answer).readLong();
    }

    private boolean locked(String name) {
        return payload(machine.query(new Out(QUERY_LOCK).writeString(name).toBytes()))
                .readBoolean();
    }

    @Test
    void aLockGoesToOneOwnerAtATimeWithStrictlyIncreasingTokens() {
        long a = open();
        long b = open();

        long first = fence(lock(a, "l", 1));
        assertEquals(WAIT, lock(b, "l", 1)[0], "another session waits");
        assertEquals(WAIT, lock(a, "l", 2)[0], "another thread of the same session waits");
        assertTrue(locked("l"));
        assertEquals(OK, unlock(a, "l", 1)[0]);
        assertFalse(locked("l"));

        long second = fence(lock(b, "l", 1));
        assertTrue(second > first, second + " > " + first);
        assertEquals(OK, unlock(b, "l", 1)[0]);
        long third = fence(lock(a, "l", 1));
        assertTrue(third > second, third + " > " + second);
    }

    @Test
    void theSameThreadReentersWithTheSameTokenAndReleasesOncePerHold() {
        long a = open();
        long token = fence(lock(a, "l", 7));
        assertEquals(token, fence(lock(a, "l", 7)));
        assertEquals(1, payload(unlock(a, "l", 7)).readLong(), "one hold left");
        assertTrue(locked("l"));
        assertEquals(0, payload(unlock(a, "l", 7)).readLong());
        assertFalse(locked("l"));
        assertEquals(REFUSED, unlock(a, "l", 7)[0], "not held any more");
    }

    @Test
    void aSetAnswersTheValueItReplacedAndTheSameWhenSentAgain() {
        long a = open();
        assertEquals(0, payload(set(a, 1, 40)).readLong(), "0 until set");
        assertEquals(40, payload(set(a, 2, 7)).readLong());
        assertEquals(40, payload(set(a, 2, 7)).readLong(), "sent again: the first answer, not its own value");

        CpStructuresStateMachine restored = new CpStructuresStateMachine();
        restored.restore(machine.snapshot());
        Out again = CpStructuresProtocol.sessionCommand(LONG_SET, a, SECRET, 2, 1);
        again.writeString("n").writeLong(7);
        assertEquals(
                40, payload(restored.apply(index + 1, time, again.toBytes())).readLong(), "after a snapshot too");
    }

    private byte[] set(long session, long seq, long value) {
        return command(LONG_SET, session, seq, 1, out -> out.writeString("n").writeLong(value));
    }

    @Test
    void anUnlockByAnotherOwnerIsRefused() {
        long a = open();
        long b = open();
        fence(lock(a, "l", 1));
        assertEquals(REFUSED, unlock(b, "l", 1)[0]);
        assertEquals(REFUSED, unlock(a, "l", 2)[0]);
        assertTrue(locked("l"));
    }

    @Test
    void aSessionSilentForItsTtlExpiresAndFreesItsLocksAndPermits() {
        long a = open();
        long b = open();
        long first = fence(lock(a, "l", 1));
        assertEquals(
                OK,
                command(
                        SEMAPHORE_INIT,
                        b,
                        ++sequence,
                        out -> out.writeString("s").writeInt(3))[0]);
        assertEquals(
                OK,
                command(
                        SEMAPHORE_ACQUIRE,
                        a,
                        ++sequence,
                        out -> out.writeString("s").writeInt(2).writeBoolean(false))[0]);
        assertEquals(1, permits("s"));

        time += TTL / 2;
        assertEquals(OK, apply(new Out(HEARTBEAT).writeLong(b).writeLong(SECRET).toBytes())[0], "b stays alive");
        time += TTL / 2;
        assertEquals(WAIT, lock(b, "l", 1)[0], "a is silent for exactly its TTL: still alive");
        time += 1;
        long second = fence(lock(b, "l", 1));
        assertTrue(second > first);
        assertFalse(machine.alive(a));
        assertEquals(3, permits("s"), "a's permits are back");

        assertEquals(EXPIRED, unlock(a, "l", 1)[0], "a never comes back");
        assertEquals(
                EXPIRED, apply(new Out(HEARTBEAT).writeLong(a).writeLong(SECRET).toBytes())[0]);
        assertEquals(EXPIRED, lock(a, "other", 1)[0]);
        assertFalse(locked("other"));
    }

    @Test
    void closingASessionFreesItsLocksAtOnce() {
        long a = open();
        fence(lock(a, "l", 1));
        apply(new Out(CLOSE_SESSION).writeLong(a).writeLong(SECRET).toBytes());
        assertFalse(locked("l"));
        assertEquals(0, machine.liveSessions());
    }

    @Test
    void aRetriedCommandAppliesOnceAndGetsTheSameAnswer() {
        long a = open();
        byte[] first = command(LONG_ADD, a, 5, 1, out -> out.writeString("n").writeLong(10));
        byte[] again = command(LONG_ADD, a, 5, 1, out -> out.writeString("n").writeLong(10));
        assertArrayEquals(first, again);
        assertEquals(10, value("n"));

        byte[] lockFirst =
                command(LOCK, a, 6, 1, out -> out.writeString("l").writeLong(1).writeBoolean(false));
        byte[] lockAgain =
                command(LOCK, a, 6, 1, out -> out.writeString("l").writeLong(1).writeBoolean(false));
        assertArrayEquals(lockFirst, lockAgain);
        assertEquals(
                0,
                payload(command(UNLOCK, a, 7, 1, out -> out.writeString("l").writeLong(1)))
                        .readLong(),
                "the retried lock counted one hold, not two");
    }

    @Test
    void aSequenceBelowTheFloorIsRefusedAsGivenUp() {
        long a = open();
        command(LONG_ADD, a, 1, 1, out -> out.writeString("n").writeLong(1));
        command(LONG_ADD, a, 4, 4, out -> out.writeString("n").writeLong(1));
        assertEquals(
                STALE, command(LONG_ADD, a, 2, 2, out -> out.writeString("n").writeLong(1))[0]);
        assertEquals(
                STALE,
                command(LONG_ADD, a, 1, 1, out -> out.writeString("n").writeLong(1))[0],
                "its answer is forgotten once the floor passed it");
        assertEquals(2, value("n"));
    }

    /** Lets {@code millis} pass with the log busy: {@code live} heartbeats every quarter TTL. */
    private void elapse(long millis, long live) {
        while (millis > 0) {
            long step = Math.min(TTL / 4, millis);
            time += step;
            millis -= step;
            apply(new Out(HEARTBEAT).writeLong(live).writeLong(SECRET).toBytes());
        }
    }

    @Test
    void aSilentLogExpiresNoSessionButABusyOneDoes() {
        long a = open();
        long b = open();
        fence(lock(a, "l", 1));
        time += 10 * TTL;
        assertEquals(WAIT, lock(b, "l", 1)[0], "no entry for 10 TTLs (no leader): a counts as renewed");
        assertTrue(machine.alive(a));
        elapse(TTL, b);
        assertTrue(machine.alive(a), "exactly one TTL of activity");
        elapse(1, b);
        assertFalse(machine.alive(a));
        assertEquals(OK, lock(b, "l", 1)[0]);
    }

    @Test
    void aRetryAcrossTheExpiryStillGetsItsAnswer() {
        long a = open();
        long b = open();
        byte[] answer = command(LONG_ADD, a, 1, 1, out -> out.writeString("n").writeLong(5));
        elapse(TTL + 1, b);
        assertFalse(machine.alive(a));
        assertArrayEquals(
                answer, command(LONG_ADD, a, 1, 1, out -> out.writeString("n").writeLong(5)));
        assertEquals(
                EXPIRED, command(LONG_ADD, a, 2, 1, out -> out.writeString("n").writeLong(5))[0]);
        elapse(TTL, b);
        assertEquals(
                EXPIRED,
                command(LONG_ADD, a, 1, 1, out -> out.writeString("n").writeLong(5))[0],
                "forgotten once kept as long as the session asked");
        assertEquals(5, value("n"));
    }

    @Test
    void semaphorePermitsBelongToTheirSession() {
        long a = open();
        long b = open();
        assertTrue(payload(command(
                        SEMAPHORE_INIT,
                        a,
                        ++sequence,
                        out -> out.writeString("s").writeInt(2)))
                .readBoolean());
        assertFalse(
                payload(command(
                                SEMAPHORE_INIT,
                                b,
                                ++sequence,
                                out -> out.writeString("s").writeInt(9)))
                        .readBoolean(),
                "the first init wins");
        assertEquals(
                OK,
                command(
                        SEMAPHORE_ACQUIRE,
                        a,
                        ++sequence,
                        out -> out.writeString("s").writeInt(2).writeBoolean(false))[0]);
        assertEquals(
                WAIT,
                command(
                        SEMAPHORE_ACQUIRE,
                        b,
                        ++sequence,
                        out -> out.writeString("s").writeInt(1).writeBoolean(false))[0]);
        assertEquals(
                REFUSED,
                command(
                        SEMAPHORE_RELEASE,
                        b,
                        ++sequence,
                        out -> out.writeString("s").writeInt(1))[0],
                "b holds none");
        assertEquals(
                REFUSED,
                command(
                        SEMAPHORE_RELEASE,
                        a,
                        ++sequence,
                        out -> out.writeString("s").writeInt(3))[0],
                "a holds two");
        assertEquals(
                OK,
                command(
                        SEMAPHORE_RELEASE,
                        a,
                        ++sequence,
                        out -> out.writeString("s").writeInt(1))[0]);
        assertEquals(1, permits("s"));
        assertEquals(
                OK,
                command(
                        SEMAPHORE_ACQUIRE,
                        b,
                        ++sequence,
                        out -> out.writeString("s").writeInt(1).writeBoolean(false))[0]);
        assertEquals(0, permits("s"));
        assertEquals(
                WAIT,
                command(
                        SEMAPHORE_ACQUIRE,
                        a,
                        ++sequence,
                        out -> out.writeString("never").writeInt(1).writeBoolean(false))[0],
                "a semaphore never initialized has no permits");
    }

    @Test
    void atomicLongs() {
        long a = open();
        assertEquals(0, value("n"));
        command(LONG_SET, a, ++sequence, out -> out.writeString("n").writeLong(40));
        assertEquals(
                42,
                payload(command(
                                LONG_ADD,
                                a,
                                ++sequence,
                                out -> out.writeString("n").writeLong(2)))
                        .readLong());
        assertFalse(payload(command(
                        LONG_CAS,
                        a,
                        ++sequence,
                        out -> out.writeString("n").writeLong(1).writeLong(7)))
                .readBoolean());
        assertTrue(payload(command(
                        LONG_CAS,
                        a,
                        ++sequence,
                        out -> out.writeString("n").writeLong(42).writeLong(7)))
                .readBoolean());
        assertEquals(7, value("n"));
        assertEquals(0, value("other"));
    }

    private static byte[] bytes(String text) {
        return text == null ? null : text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    private static String text(byte[] answer) {
        byte[] value = payload(answer).readNullable();
        return value == null ? null : new String(value, java.nio.charset.StandardCharsets.UTF_8);
    }

    private String reference(String name) {
        return text(machine.query(new Out(QUERY_REFERENCE).writeString(name).toBytes()));
    }

    private byte[] refer(long session, long seq, String name, String value, boolean answerReplaced) {
        return command(
                REFERENCE_SET,
                session,
                seq,
                out -> out.writeString(name).writeNullable(bytes(value)).writeBoolean(answerReplaced));
    }

    private byte[] exchange(long session, long seq, String name, String expected, String update) {
        return command(
                REFERENCE_CAS,
                session,
                seq,
                out -> out.writeString(name).writeNullable(bytes(expected)).writeNullable(bytes(update)));
    }

    @Test
    void aReferenceStartsWithoutAValueAndNullErasesIt() {
        long a = open();
        assertNull(reference("r"));
        assertNull(text(refer(a, ++sequence, "r", "one", true)));
        assertEquals("one", text(refer(a, ++sequence, "r", "", true)));
        assertEquals("", reference("r"), "the empty value is a value");
        assertEquals("", text(refer(a, ++sequence, "r", null, true)));
        assertNull(reference("r"));
        assertArrayEquals(
                new byte[] {OK}, refer(a, ++sequence, "r", "two", false), "a set does not send the old value back");
        assertNull(reference("other"));
    }

    @Test
    void aReferenceIsReplacedOnlyWhenItsBytesAreTheExpectedOnes() {
        long a = open();
        assertFalse(payload(exchange(a, ++sequence, "r", "", "one")).readBoolean(), "empty is not absent");
        assertTrue(payload(exchange(a, ++sequence, "r", null, "one")).readBoolean());
        assertFalse(payload(exchange(a, ++sequence, "r", null, "two")).readBoolean());
        assertFalse(payload(exchange(a, ++sequence, "r", "One", "two")).readBoolean());
        assertEquals("one", reference("r"));
        assertTrue(payload(exchange(a, ++sequence, "r", "one", "two")).readBoolean());
        assertTrue(payload(exchange(a, ++sequence, "r", "two", null)).readBoolean());
        assertNull(reference("r"));
    }

    @Test
    void aReferenceChangeSentAgainAppliesOnceAndGetsTheSameAnswerAfterASnapshotToo() {
        long a = open();
        long b = open();
        long first = ++sequence;
        assertTrue(payload(exchange(a, first, "r", null, "a")).readBoolean());
        refer(b, 1, "r", null, false);
        CpStructuresStateMachine restored = new CpStructuresStateMachine();
        restored.restore(machine.snapshot());
        Out again = CpStructuresProtocol.sessionCommand(REFERENCE_CAS, a, SECRET, first, first)
                .writeString("r")
                .writeNullable(null)
                .writeNullable(bytes("a"));
        assertTrue(payload(restored.apply(index + 1, time, again.toBytes())).readBoolean());
        assertTrue(payload(apply(again.toBytes())).readBoolean(), "the answer of the first attempt");
        assertNull(reference("r"), "the change is not made a second time");
    }

    @Test
    void referencesSurviveASnapshotAndAStateWithoutThemKeepsTheFirstVersion() {
        long a = open();
        refer(a, ++sequence, "r", "é", false);
        refer(a, ++sequence, "empty", "", false);
        CpStructuresStateMachine copy = new CpStructuresStateMachine();
        copy.restore(machine.snapshot());
        assertArrayEquals(machine.snapshot(), copy.snapshot());
        assertArrayEquals(machine.snapshot(), machine.captureSnapshot().get());
        assertEquals(
                "é", text(copy.query(new Out(QUERY_REFERENCE).writeString("r").toBytes())));
        assertEquals(
                "",
                text(copy.query(new Out(QUERY_REFERENCE).writeString("empty").toBytes())));
        assertEquals(2, machine.snapshot()[0]);

        refer(a, ++sequence, "r", null, false);
        refer(a, ++sequence, "empty", null, false);
        assertEquals(1, machine.snapshot()[0], "readable by a member that does not know references");
        copy.restore(machine.snapshot());
        assertArrayEquals(machine.snapshot(), copy.snapshot());
        assertNull(text(copy.query(new Out(QUERY_REFERENCE).writeString("r").toBytes())));
    }

    @Test
    void aSnapshotKeepsAdjustedSemaphoresAndReferencesTogether() {
        long a = open();
        long b = open();
        command(SEMAPHORE_INIT, a, ++sequence, out -> out.writeString("s").writeInt(3));
        command(SEMAPHORE_DRAIN, a, ++sequence, out -> out.writeString("s"));
        command(SEMAPHORE_REDUCE, b, ++sequence, out -> out.writeString("s").writeInt(2));
        long waits = ++sequence;
        byte[] queued = command(
                SEMAPHORE_ACQUIRE,
                b,
                waits,
                out -> out.writeString("s").writeInt(1).writeBoolean(true));
        assertEquals(QUEUED, queued[0]);
        byte[] withoutReferences = machine.snapshot();
        assertEquals(1, withoutReferences[0], "changed permits alone keep the first version");
        CpStructuresStateMachine first = new CpStructuresStateMachine();
        first.restore(withoutReferences);
        assertArrayEquals(withoutReferences, first.snapshot());

        refer(a, ++sequence, "r", "é", false);
        assertEquals(2, machine.snapshot()[0]);
        CpStructuresStateMachine copy = new CpStructuresStateMachine();
        copy.restore(machine.snapshot());
        assertArrayEquals(machine.snapshot(), copy.snapshot());
        assertEquals(-2, permits(copy, "s"), "three held, one in total");
        assertEquals(
                "é", text(copy.query(new Out(QUERY_REFERENCE).writeString("r").toBytes())));

        // Two permits more serve nobody yet, the third goes to the waiter of the snapshot.
        byte[] watch = new Out(WATCH_GRANT).writeLong(b).writeLong(waits).toBytes();
        for (int permits : new int[] {2, 1}) {
            assertNull(copy.watch(watch));
            long seq = ++sequence;
            byte[] increase = CpStructuresProtocol.sessionCommand(SEMAPHORE_INCREASE, a, SECRET, seq, seq)
                    .writeString("s")
                    .writeInt(permits)
                    .toBytes();
            assertArrayEquals(apply(increase), copy.apply(index, time, increase));
            assertEquals(0, permits(copy, "s"));
            assertArrayEquals(machine.snapshot(), copy.snapshot());
        }
        assertEquals(OK, copy.watch(watch)[0]);
        assertEquals(
                "é", text(copy.query(new Out(QUERY_REFERENCE).writeString("r").toBytes())));
    }

    @Test
    void aReferenceBeyondTheLimitIsRefusedBeforeItEntersTheLog() {
        byte[] largest = new byte[REFERENCE_MAX];
        byte[] tooLong = new byte[REFERENCE_MAX + 1];
        machine.check(CpStructuresProtocol.sessionCommand(REFERENCE_CAS, 1, SECRET, 1, 1)
                .writeString("r")
                .writeNullable(largest)
                .writeNullable(largest)
                .toBytes());
        for (byte[][] values : new byte[][][] {{tooLong, null}, {null, tooLong}}) {
            byte[] command = CpStructuresProtocol.sessionCommand(REFERENCE_CAS, 1, SECRET, 1, 1)
                    .writeString("r")
                    .writeNullable(values[0])
                    .writeNullable(values[1])
                    .toBytes();
            assertThrows(IllegalArgumentException.class, () -> machine.check(command));
        }
        byte[] set = CpStructuresProtocol.sessionCommand(REFERENCE_SET, 1, SECRET, 1, 1)
                .writeString("r")
                .writeNullable(tooLong)
                .writeBoolean(false)
                .toBytes();
        assertThrows(IllegalArgumentException.class, () -> machine.check(set));
    }

    @Test
    void aSnapshotRestoresTheWholeState() {
        long a = open();
        long b = open();
        fence(lock(a, "l", 1));
        lock(a, "l", 1);
        command(SEMAPHORE_INIT, b, ++sequence, out -> out.writeString("s").writeInt(5));
        command(
                SEMAPHORE_ACQUIRE,
                b,
                ++sequence,
                out -> out.writeString("s").writeInt(2).writeBoolean(false));
        command(LONG_ADD, a, ++sequence, out -> out.writeString("n").writeLong(9));
        time += TTL + 1;
        long c = open();

        CpStructuresStateMachine copy = new CpStructuresStateMachine();
        copy.restore(machine.snapshot());
        assertArrayEquals(machine.snapshot(), copy.snapshot());

        // The copy goes on exactly as the original.
        Out next = CpStructuresProtocol.sessionCommand(LOCK, c, SECRET, 1, 1)
                .writeString("l")
                .writeLong(3)
                .writeBoolean(false);
        assertArrayEquals(machine.apply(++index, time, next.toBytes()), copy.apply(index, time, next.toBytes()));
        assertArrayEquals(machine.snapshot(), copy.snapshot());
    }

    @Test
    void replayingTheSameLogGivesTheSameStateAndAnswers() {
        Random random = new Random(42);
        List<Long> sessions = new ArrayList<>();
        List<byte[]> answers = new ArrayList<>();
        for (int i = 0; i < 2_000; i++) {
            time += random.nextInt(200);
            int pick = random.nextInt(14);
            if (pick == 0 || sessions.isEmpty()) {
                byte[] answer = apply(new Out(OPEN_SESSION)
                        .writeLong(TTL)
                        .writeLong(TTL)
                        .writeLong(SECRET)
                        .toBytes());
                answers.add(answer);
                sessions.add(payload(answer).readLong());
                continue;
            }
            long session = sessions.get(random.nextInt(sessions.size()));
            String name = "x" + random.nextInt(3);
            long thread = random.nextInt(2);
            int permits = 1 + random.nextInt(2);
            byte[] answer = switch (pick) {
                case 1 ->
                    apply(new Out(HEARTBEAT)
                            .writeLong(session)
                            .writeLong(SECRET)
                            .toBytes());
                case 2, 3 -> lock(session, name, thread);
                case 4 -> unlock(session, name, thread);
                case 5 ->
                    command(
                            SEMAPHORE_INIT,
                            session,
                            ++sequence,
                            out -> out.writeString(name).writeInt(3));
                case 6 ->
                    command(
                            SEMAPHORE_ACQUIRE,
                            session,
                            ++sequence,
                            out -> out.writeString(name).writeInt(permits).writeBoolean(false));
                case 7 ->
                    command(
                            SEMAPHORE_RELEASE,
                            session,
                            ++sequence,
                            out -> out.writeString(name).writeInt(permits));
                case 8 -> refer(session, ++sequence, name, thread == 0 ? null : "v" + permits, true);
                case 9 -> exchange(session, ++sequence, name, thread == 0 ? null : "v1", "v" + permits);
                case 10 ->
                    command(
                            LATCH_SET,
                            session,
                            ++sequence,
                            out -> out.writeString(name).writeInt(permits));
                case 11 -> {
                    long round = payload(machine.query(
                                    new Out(QUERY_LATCH).writeString(name).toBytes()))
                            .readLong();
                    yield command(
                            LATCH_COUNT_DOWN,
                            session,
                            ++sequence,
                            out -> out.writeString(name).writeLong(round));
                }
                default ->
                    command(
                            LONG_ADD,
                            session,
                            ++sequence,
                            out -> out.writeString(name).writeLong(1));
            };
            answers.add(answer);
        }

        CpStructuresStateMachine replica = new CpStructuresStateMachine();
        for (int i = 0; i < log.size(); i++) {
            assertArrayEquals(answers.get(i), replica.apply(i + 1, times.get(i), log.get(i)), "answer " + i);
        }
        assertArrayEquals(machine.snapshot(), replica.snapshot());
    }

    private int permits(String name) {
        return permits(machine, name);
    }

    private static int permits(CpStructuresStateMachine of, String name) {
        return payload(of.query(new Out(QUERY_SEMAPHORE).writeString(name).toBytes()))
                .readInt();
    }

    private long value(String name) {
        return payload(machine.query(new Out(QUERY_LONG).writeString(name).toBytes()))
                .readLong();
    }

    /**
     * Two members with different TTLs (30 s and 120 s). The first dies holding a lock; the second
     * writes every 40 s, a silence longer than half the dead session's TTL each time. The dead
     * session is renewed by one silence at most, then expires and frees the lock.
     */
    @Test
    void aDeadSessionExpiresEvenWhenTheLiveMembersHaveALongerTtl() {
        time = 1_000_000;
        long dead = payload(apply(new Out(OPEN_SESSION)
                        .writeLong(30_000)
                        .writeLong(70_000)
                        .writeLong(SECRET)
                        .toBytes()))
                .readLong();
        assertEquals(
                OK,
                apply(CpStructuresProtocol.sessionCommand(LOCK, dead, SECRET, 1, 1)
                        .writeString("l")
                        .writeLong(1)
                        .writeBoolean(false)
                        .toBytes())[0]);
        long live = payload(apply(new Out(OPEN_SESSION)
                        .writeLong(120_000)
                        .writeLong(160_000)
                        .writeLong(SECRET)
                        .toBytes()))
                .readLong();
        for (int i = 1; i <= 3; i++) {
            time += 40_000;
            assertEquals(
                    OK,
                    apply(new Out(HEARTBEAT).writeLong(live).writeLong(SECRET).toBytes())[0]);
        }
        assertFalse(machine.alive(dead), "120 s of entries after the last command of a session whose TTL is 30 s");
        assertTrue(machine.alive(live));
        assertEquals(
                OK,
                apply(CpStructuresProtocol.sessionCommand(LOCK, live, SECRET, 1, 1)
                        .writeString("l")
                        .writeLong(2)
                        .writeBoolean(false)
                        .toBytes())[0],
                "the lock is free");
    }

    @Test
    void aLiveSessionStillOutlivesASilenceOfTheGroup() {
        long a = open();
        time += TTL / 3;
        apply(new Out(HEARTBEAT).writeLong(a).writeLong(SECRET).toBytes());
        time += 5 * TTL; // no leader for five TTLs
        assertEquals(OK, apply(new Out(HEARTBEAT).writeLong(a).writeLong(SECRET).toBytes())[0]);
        assertTrue(machine.alive(a));
    }

    @Test
    void aGrantRetriedAfterItsSessionExpiredAnswersExpired() {
        long a = open();
        byte[] take = CpStructuresProtocol.sessionCommand(LOCK, a, SECRET, 1, 1)
                .writeString("l")
                .writeLong(1)
                .writeBoolean(false)
                .toBytes();
        assertEquals(OK, apply(take)[0]);
        long b = open();
        for (int i = 0; i < 4; i++) { // b lives on, a is silent: it expires after its TTL
            time += TTL / 3;
            apply(new Out(HEARTBEAT).writeLong(b).writeLong(SECRET).toBytes());
        }
        assertFalse(machine.alive(a));
        assertEquals(OK, lock(b, "l", 1)[0]);
        assertEquals(EXPIRED, apply(take)[0], "a's grant was freed with its session: the retry learns it");
    }

    @Test
    void anotherSecretActsOnNoSession() {
        long a = open();
        assertEquals(OK, lock(a, "l", 1)[0]);
        long forged = SECRET + 1;
        assertEquals(
                REFUSED,
                apply(CpStructuresProtocol.sessionCommand(UNLOCK, a, forged, 50, 50)
                        .writeString("l")
                        .writeLong(1)
                        .toBytes())[0]);
        assertEquals(
                REFUSED, apply(new Out(HEARTBEAT).writeLong(a).writeLong(forged).toBytes())[0]);
        assertEquals(
                REFUSED,
                apply(new Out(CLOSE_SESSION).writeLong(a).writeLong(forged).toBytes())[0]);
        assertTrue(machine.alive(a));
        assertTrue(
                payload(machine.query(new Out(QUERY_LOCK).writeString("l").toBytes()))
                        .readBoolean(),
                "still locked by a");
    }

    @Test
    void cancelUndoesAGrantAndRefusesACommandThatComesLater() {
        long a = open();
        long b = open();
        // granted, then cancelled: the lock is free again
        assertEquals(
                OK,
                apply(CpStructuresProtocol.sessionCommand(LOCK, a, SECRET, 1, 1)
                        .writeString("l")
                        .writeLong(1)
                        .writeBoolean(false)
                        .toBytes())[0]);
        byte[] undone = apply(CpStructuresProtocol.sessionCommand(CANCEL, a, SECRET, 2, 1)
                .writeLong(1)
                .writeByte(LOCK)
                .writeString("l")
                .writeLong(1)
                .toBytes());
        assertTrue(payload(undone).readBoolean(), "the grant was undone");
        assertEquals(OK, lock(b, "l", 9)[0], "free for b");
        // cancelled before it arrives: it then changes nothing
        assertTrue(payload(apply(CpStructuresProtocol.sessionCommand(SEMAPHORE_INIT, b, SECRET, 50, 50)
                        .writeString("s")
                        .writeInt(1)
                        .toBytes()))
                .readBoolean());
        byte[] early = apply(CpStructuresProtocol.sessionCommand(CANCEL, a, SECRET, 4, 3)
                .writeLong(3)
                .writeByte(SEMAPHORE_ACQUIRE)
                .writeString("s")
                .writeInt(1)
                .toBytes());
        assertFalse(payload(early).readBoolean());
        assertEquals(
                STALE,
                apply(CpStructuresProtocol.sessionCommand(SEMAPHORE_ACQUIRE, a, SECRET, 3, 3)
                        .writeString("s")
                        .writeInt(1)
                        .writeBoolean(false)
                        .toBytes())[0]);
        assertEquals(
                1,
                payload(machine.query(new Out(QUERY_SEMAPHORE).writeString("s").toBytes()))
                        .readInt());
    }

    private long queueLock(long session, String name, long thread, byte expected) {
        long seq = ++sequence;
        assertEquals(
                expected,
                command(
                        LOCK,
                        session,
                        seq,
                        1,
                        out -> out.writeString(name).writeLong(thread).writeBoolean(true))[0]);
        return seq;
    }

    private long queueAcquire(long session, String name, int permits, byte expected) {
        long seq = ++sequence;
        assertEquals(
                expected,
                command(
                        SEMAPHORE_ACQUIRE,
                        session,
                        seq,
                        1,
                        out -> out.writeString(name).writeInt(permits).writeBoolean(true))[0]);
        return seq;
    }

    private byte[] watchGrant(long session, long seq) {
        return machine.watch(
                new Out(WATCH_GRANT).writeLong(session).writeLong(seq).toBytes());
    }

    @Test
    void waitersOfALockAreGrantedInTheirOrderWithoutAskingAgain() {
        long a = open();
        long b = open();
        long c = open();
        long first = fence(lock(a, "l", 1));
        long bWaits = queueLock(b, "l", 2, QUEUED);
        long cWaits = queueLock(c, "l", 3, QUEUED);
        assertEquals(null, watchGrant(b, bWaits), "b still waits");
        assertEquals(WAIT, lock(a, "l", 4)[0], "a lock without wait does not queue");

        long entries = index;
        unlock(a, "l", 1);
        assertEquals(entries + 1, index, "one entry grants it");
        long second = fence(watchGrant(b, bWaits));
        assertEquals(index, second, "token of the entry that granted it");
        assertTrue(second > first);
        assertEquals(null, watchGrant(c, cWaits), "c waits behind b");
        assertEquals(
                second,
                fence(command(
                        LOCK,
                        b,
                        bWaits,
                        1,
                        out -> out.writeString("l").writeLong(2).writeBoolean(true))),
                "a retry of b gets the grant");

        // b's session ends: c gets the lock, and b's grant is no longer claimable
        apply(new Out(CLOSE_SESSION).writeLong(b).writeLong(SECRET).toBytes());
        long third = fence(watchGrant(c, cWaits));
        assertTrue(third > second);
        assertEquals(EXPIRED, watchGrant(b, bWaits)[0]);
        assertEquals(STALE, watchGrant(c, 999)[0], "no such command");
    }

    @Test
    void waitersOfASemaphoreAreServedFirstComeFirstServed() {
        long a = open();
        long b = open();
        long c = open();
        command(SEMAPHORE_INIT, a, ++sequence, out -> out.writeString("s").writeInt(2));
        queueAcquire(a, "s", 2, OK);
        long bWaits = queueAcquire(b, "s", 2, QUEUED);
        long cWaits = queueAcquire(c, "s", 1, QUEUED);
        command(SEMAPHORE_RELEASE, a, ++sequence, out -> out.writeString("s").writeInt(1));
        assertEquals(null, watchGrant(c, cWaits), "c does not pass b, which waits for two");
        assertEquals(
                WAIT,
                command(
                        SEMAPHORE_ACQUIRE,
                        a,
                        ++sequence,
                        out -> out.writeString("s").writeInt(1).writeBoolean(false))[0],
                "nor does a newcomer");
        command(SEMAPHORE_RELEASE, a, ++sequence, out -> out.writeString("s").writeInt(1));
        assertEquals(OK, watchGrant(b, bWaits)[0]);
        assertEquals(null, watchGrant(c, cWaits));
        command(SEMAPHORE_RELEASE, b, ++sequence, out -> out.writeString("s").writeInt(1));
        assertEquals(OK, watchGrant(c, cWaits)[0]);
        assertEquals(
                0,
                payload(machine.query(new Out(QUERY_SEMAPHORE).writeString("s").toBytes()))
                        .readInt());
    }

    @Test
    void aCancelledWaiterLeavesTheQueue() {
        long a = open();
        long b = open();
        long c = open();
        fence(lock(a, "l", 1));
        long bWaits = queueLock(b, "l", 2, QUEUED);
        long cWaits = queueLock(c, "l", 3, QUEUED);
        byte[] cancelled = command(
                CANCEL,
                b,
                ++sequence,
                1,
                out -> out.writeLong(bWaits)
                        .writeByte(LOCK)
                        .writeString("l")
                        .writeLong(2)
                        .writeBoolean(true));
        assertFalse(payload(cancelled).readBoolean(), "nothing granted to undo");
        assertEquals(STALE, watchGrant(b, bWaits)[0]);
        unlock(a, "l", 1);
        assertEquals(OK, watchGrant(c, cWaits)[0], "c, not b");
    }

    @Test
    void aSessionThatExpiresWhileWaitingLeavesTheQueueAndItsRetryAnswersExpired() {
        long a = open();
        fence(lock(a, "l", 1));
        long b = open();
        long bWaits = queueLock(b, "l", 2, QUEUED);
        elapse(TTL + 1, a); // b silent for its TTL
        assertEquals(EXPIRED, watchGrant(b, bWaits)[0]);
        assertEquals(
                EXPIRED,
                command(
                        LOCK,
                        b,
                        bWaits,
                        1,
                        out -> out.writeString("l").writeLong(2).writeBoolean(true))[0]);
        unlock(a, "l", 1);
        assertFalse(locked("l"), "nobody left to grant it to");
    }

    @Test
    void aSnapshotKeepsTheQueues() {
        long a = open();
        long b = open();
        long c = open();
        fence(lock(a, "l", 1));
        long bWaits = queueLock(b, "l", 2, QUEUED);
        command(SEMAPHORE_INIT, a, ++sequence, out -> out.writeString("s").writeInt(1));
        queueAcquire(a, "s", 1, OK);
        long cWaits = queueAcquire(c, "s", 1, QUEUED);
        byte[] beforeGrants = machine.snapshot();
        var captured = machine.captureSnapshot();

        CpStructuresStateMachine copy = new CpStructuresStateMachine();
        copy.restore(machine.snapshot());
        assertArrayEquals(machine.snapshot(), copy.snapshot());
        byte[] release = CpStructuresProtocol.sessionCommand(UNLOCK, a, SECRET, ++sequence, 1)
                .writeString("l")
                .writeLong(1)
                .toBytes();
        assertArrayEquals(machine.apply(++index, time, release), copy.apply(index, time, release));
        assertArrayEquals(
                watchGrant(b, bWaits),
                copy.watch(new Out(WATCH_GRANT).writeLong(b).writeLong(bWaits).toBytes()));
        byte[] give = CpStructuresProtocol.sessionCommand(SEMAPHORE_RELEASE, a, SECRET, ++sequence, 1)
                .writeString("s")
                .writeInt(1)
                .toBytes();
        assertArrayEquals(machine.apply(++index, time, give), copy.apply(index, time, give));
        assertEquals(
                OK,
                copy.watch(new Out(WATCH_GRANT).writeLong(c).writeLong(cWaits).toBytes())[0]);
        assertArrayEquals(machine.snapshot(), copy.snapshot());
        assertArrayEquals(beforeGrants, captured.get(), "the frozen queues, permits and answers precede both grants");
    }

    @Test
    void checkAcceptsWholeCommandsOnlyAndApplyFollowsIt() {
        List<byte[]> valid = List.of(
                new Out(OPEN_SESSION)
                        .writeLong(TTL)
                        .writeLong(TTL)
                        .writeLong(SECRET)
                        .toBytes(),
                new Out(HEARTBEAT).writeLong(1).writeLong(SECRET).toBytes(),
                new Out(CLOSE_SESSION).writeLong(1).writeLong(SECRET).toBytes(),
                CpStructuresProtocol.sessionCommand(LOCK, 1, SECRET, 1, 1)
                        .writeString("l")
                        .writeLong(1)
                        .writeBoolean(true)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(UNLOCK, 1, SECRET, 1, 1)
                        .writeString("l")
                        .writeLong(1)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(SEMAPHORE_INIT, 1, SECRET, 1, 1)
                        .writeString("s")
                        .writeInt(2)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(SEMAPHORE_ACQUIRE, 1, SECRET, 1, 1)
                        .writeString("s")
                        .writeInt(1)
                        .writeBoolean(false)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(SEMAPHORE_RELEASE, 1, SECRET, 1, 1)
                        .writeString("s")
                        .writeInt(1)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(LONG_SET, 1, SECRET, 1, 1)
                        .writeString("n")
                        .writeLong(5)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(LONG_ADD, 1, SECRET, 1, 1)
                        .writeString("n")
                        .writeLong(5)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(LONG_CAS, 1, SECRET, 1, 1)
                        .writeString("n")
                        .writeLong(5)
                        .writeLong(6)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(REFERENCE_SET, 1, SECRET, 1, 1)
                        .writeString("r")
                        .writeNullable(bytes("value"))
                        .writeBoolean(true)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(REFERENCE_CAS, 1, SECRET, 1, 1)
                        .writeString("r")
                        .writeNullable(bytes("value"))
                        .writeNullable(null)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(LATCH_SET, 1, SECRET, 1, 1)
                        .writeString("l")
                        .writeInt(3)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(LATCH_COUNT_DOWN, 1, SECRET, 1, 1)
                        .writeString("l")
                        .writeLong(7)
                        .toBytes(),
                CpStructuresProtocol.sessionCommand(CANCEL, 1, SECRET, 2, 1)
                        .writeLong(1)
                        .writeByte(LOCK)
                        .writeString("l")
                        .writeLong(1)
                        .writeBoolean(true)
                        .toBytes());
        for (byte[] command : valid) {
            machine.check(command);
            for (int length = 0; length < command.length; length++) {
                byte[] cut = java.util.Arrays.copyOf(command, length);
                assertThrows(
                        RuntimeException.class, () -> machine.check(cut), "type " + command[0] + " cut at " + length);
            }
            byte[] longer = java.util.Arrays.copyOf(command, command.length + 1);
            assertThrows(IllegalArgumentException.class, () -> machine.check(longer), "type " + command[0]);
        }
        assertThrows(IllegalArgumentException.class, () -> machine.check(new byte[] {(byte) 0x7F}));
        for (byte[] command : valid) {
            apply(command);
        }
    }

    @Test
    void randomBytesAreRefusedByCheckOrApplyWithoutFailing() {
        Random random = new Random(290);
        long session = open();
        byte[] valid = CpStructuresProtocol.sessionCommand(LOCK, session, SECRET, 1, 1)
                .writeString("l")
                .writeLong(1)
                .writeBoolean(true)
                .toBytes();
        for (int i = 0; i < 20_000; i++) {
            byte[] command = java.util.Arrays.copyOf(valid, valid.length);
            for (int flips = 1 + random.nextInt(3); flips > 0; flips--) {
                command[random.nextInt(command.length)] = (byte) random.nextInt(256);
            }
            boolean accepted;
            try {
                machine.check(command);
                accepted = true;
            } catch (RuntimeException e) {
                accepted = false;
            }
            if (accepted) {
                apply(command);
            }
        }
    }

    @Test
    void aCancelWithNothingToGiveBackChangesNothing() {
        long a = open();
        assertEquals(OK, command(LONG_SET, a, 1, out -> out.writeString("n").writeLong(7))[0]);
        assertTrue(payload(command(
                        SEMAPHORE_INIT, a, 2, out -> out.writeString("s").writeInt(3)))
                .readBoolean());
        assertEquals(
                OK,
                command(
                        SEMAPHORE_ACQUIRE,
                        a,
                        3,
                        out -> out.writeString("s").writeInt(2).writeBoolean(false))[0]);
        // each targets a command answered OK; none names permits it could give back
        List<byte[]> forged = List.of(
                cancelOf(a, 4, 1, "no-such-semaphore", 0),
                cancelOf(a, 5, 1, "no-such-semaphore", 1),
                cancelOf(a, 6, 3, "s", 0),
                cancelOf(a, 7, 3, "s", -5),
                cancelOf(a, 8, 3, "s", Integer.MIN_VALUE),
                cancelOf(a, 9, 3, "s", 3));
        for (byte[] cancel : forged) {
            machine.check(cancel);
            assertFalse(payload(apply(cancel)).readBoolean(), "nothing given back");
        }
        assertEquals(
                1,
                payload(machine.query(new Out(QUERY_SEMAPHORE).writeString("s").toBytes()))
                        .readInt(),
                "the 2 permits are still held");
        assertEquals(OK, command(LONG_ADD, a, 10, out -> out.writeString("n").writeLong(1))[0], "the machine goes on");
    }

    private byte[] cancelOf(long session, long seq, long target, String semaphore, int permits) {
        return CpStructuresProtocol.sessionCommand(CANCEL, session, SECRET, seq, 1)
                .writeLong(target)
                .writeByte(SEMAPHORE_ACQUIRE)
                .writeString(semaphore)
                .writeInt(permits)
                .writeBoolean(false)
                .toBytes();
    }

    @Test
    void anyCancelThatCheckAcceptsAppliesWithoutFailing() {
        Random random = new Random(579);
        long a = open();
        String[] names = {"s", "l", "none"};
        assertTrue(payload(command(
                        SEMAPHORE_INIT, a, 1, out -> out.writeString("s").writeInt(4)))
                .readBoolean());
        long seq = 1;
        for (int i = 0; i < 20_000; i++) {
            seq++;
            String name = names[random.nextInt(names.length)];
            byte[] grant = random.nextBoolean()
                    ? CpStructuresProtocol.sessionCommand(SEMAPHORE_ACQUIRE, a, SECRET, seq, 1)
                            .writeString(name)
                            .writeInt(random.nextInt(4) - 1)
                            .writeBoolean(random.nextBoolean())
                            .toBytes()
                    : CpStructuresProtocol.sessionCommand(LOCK, a, SECRET, seq, 1)
                            .writeString(name)
                            .writeLong(random.nextInt(3))
                            .writeBoolean(random.nextBoolean())
                            .toBytes();
            machine.check(grant);
            apply(grant);
            seq++;
            boolean lock = random.nextBoolean();
            Out cancel = CpStructuresProtocol.sessionCommand(CANCEL, a, SECRET, seq, 1)
                    .writeLong(1 + random.nextInt((int) seq))
                    .writeByte(lock ? LOCK : SEMAPHORE_ACQUIRE)
                    .writeString(names[random.nextInt(names.length)]);
            byte[] bytes = lock
                    ? cancel.writeLong(random.nextInt(3)).writeBoolean(false).toBytes()
                    : cancel.writeInt(random.nextInt(7) - 3).writeBoolean(false).toBytes();
            machine.check(bytes);
            assertEquals(OK, apply(bytes)[0]);
        }
    }

    private byte[] destroy(long session, Kind kind, String name) {
        return command(
                DESTROY, session, ++sequence, out -> out.writeString(name).writeByte(kind.code));
    }

    private static List<String> names(CpStructuresStateMachine machine, Kind kind) {
        List<String> names = new ArrayList<>();
        boolean more = true;
        while (more) {
            In in = payload(machine.query(new Out(QUERY_OBJECTS)
                    .writeString(names.isEmpty() ? "" : names.getLast())
                    .writeByte(kind.code)
                    .writeBoolean(names.isEmpty())
                    .toBytes()));
            more = in.readBoolean();
            int count = in.readCount();
            assertTrue(count > 0 || !more);
            for (int i = 0; i < count; i++) names.add(in.readString());
        }
        return names;
    }

    private java.util.Map<String, Long> measures(Kind kind, String name) {
        In in = payload(machine.query(
                new Out(QUERY_MEASURES).writeString(name).writeByte(kind.code).toBytes()));
        var measures = new java.util.TreeMap<String, Long>();
        for (int i = in.readCount(); i > 0; i--) measures.put(in.readString(), in.readLong());
        return measures;
    }

    @Test
    void aDestroyedNumberStartsAgainFromZeroAndARepetitionDoesNotDestroyTheNextOne() {
        long a = open();
        set(a, 100, 40);
        assertEquals(List.of("n"), names(machine, Kind.ATOMIC_LONG));
        assertEquals(java.util.Map.of("value", 40L), measures(Kind.ATOMIC_LONG, "n"));
        sequence = 200;
        assertTrue(payload(destroy(a, Kind.ATOMIC_LONG, "n")).readBoolean());
        assertEquals(List.of(), names(machine, Kind.ATOMIC_LONG));
        assertEquals(0, payload(set(a, 300, 7)).readLong(), "a new number");
        byte[] repeated =
                command(DESTROY, a, 201, 1, out -> out.writeString("n").writeByte(Kind.ATOMIC_LONG.code));
        assertTrue(payload(repeated).readBoolean(), "the first answer again");
        assertEquals(java.util.Map.of("value", 7L), measures(Kind.ATOMIC_LONG, "n"));
        sequence = 400;
        assertTrue(payload(destroy(a, Kind.ATOMIC_LONG, "n")).readBoolean());
        assertFalse(payload(destroy(a, Kind.ATOMIC_LONG, "n")).readBoolean(), "nothing left");
    }

    @Test
    void whatASessionHoldsOrWaitsForIsNotDestroyed() {
        long a = open();
        long b = open();
        long first = fence(lock(a, "l", 1));
        assertEquals(REFUSED, destroy(b, Kind.LOCK, "l")[0]);
        assertTrue(locked("l"));
        assertEquals(java.util.Map.of("holds", 1L, "waiters", 0L), measures(Kind.LOCK, "l"));
        unlock(a, "l", 1);
        assertFalse(payload(destroy(b, Kind.LOCK, "l")).readBoolean());
        assertTrue(fence(lock(b, "l", 1)) > first);

        command(SEMAPHORE_INIT, a, ++sequence, out -> out.writeString("s").writeInt(2));
        command(
                SEMAPHORE_ACQUIRE,
                a,
                ++sequence,
                out -> out.writeString("s").writeInt(2).writeBoolean(false));
        assertEquals(REFUSED, destroy(b, Kind.SEMAPHORE, "s")[0], "permits are out");
        assertEquals(java.util.Map.of("available", 0L, "held", 2L, "waiters", 0L), measures(Kind.SEMAPHORE, "s"));
        command(SEMAPHORE_RELEASE, a, ++sequence, out -> out.writeString("s").writeInt(2));
        command(
                SEMAPHORE_ACQUIRE,
                b,
                ++sequence,
                out -> out.writeString("s").writeInt(5).writeBoolean(true));
        assertEquals(REFUSED, destroy(a, Kind.SEMAPHORE, "s")[0], "someone waits for permits");
        time += TTL / 2;
        apply(new Out(HEARTBEAT).writeLong(a).writeLong(SECRET).toBytes());
        apply(new Out(CLOSE_SESSION).writeLong(b).writeLong(SECRET).toBytes());
        assertTrue(payload(destroy(a, Kind.SEMAPHORE, "s")).readBoolean());
        assertEquals(
                REFUSED,
                command(
                        SEMAPHORE_RELEASE,
                        a,
                        ++sequence,
                        out -> out.writeString("s").writeInt(1))[0],
                "nothing of the old semaphore comes back");
        assertEquals(List.of(), names(machine, Kind.SEMAPHORE));
    }

    @Test
    void aLatchAboveZeroIsNotDestroyed() {
        long a = open();
        command(LATCH_SET, a, ++sequence, out -> out.writeString("l").writeInt(1));
        assertEquals(List.of("l"), names(machine, Kind.COUNT_DOWN_LATCH));
        assertEquals(java.util.Map.of("count", 1L), measures(Kind.COUNT_DOWN_LATCH, "l"));
        assertEquals(REFUSED, destroy(a, Kind.COUNT_DOWN_LATCH, "l")[0], "its waiters would take it for the end");
        assertEquals(java.util.Map.of("count", 1L), measures(Kind.COUNT_DOWN_LATCH, "l"), "nothing changed");
        In open = payload(machine.query(new Out(QUERY_LATCH).writeString("l").toBytes()));
        long round = open.readLong();
        command(LATCH_COUNT_DOWN, a, ++sequence, out -> out.writeString("l").writeLong(round));
        assertFalse(payload(destroy(a, Kind.COUNT_DOWN_LATCH, "l")).readBoolean());
        assertEquals(List.of(), names(machine, Kind.COUNT_DOWN_LATCH));
        assertEquals(java.util.Map.of("count", 0L), measures(Kind.COUNT_DOWN_LATCH, "l"));
    }

    @Test
    void aLogWithDestructionsGivesTheSameStateFromASnapshotOrFromTheStart() {
        long a = open();
        for (int i = 0; i < 2_500; i++) {
            String name = "é" + i;
            command(LONG_SET, a, ++sequence, out -> out.writeString(name).writeLong(1));
            if (i % 3 == 0) destroy(a, Kind.ATOMIC_LONG, name);
        }
        var names = names(machine, Kind.ATOMIC_LONG);
        assertEquals(1_666, names.size(), "read over several pages");
        assertEquals(names.stream().sorted().distinct().toList(), names);
        var restored = new CpStructuresStateMachine();
        restored.restore(machine.snapshot());
        assertEquals(names, names(restored, Kind.ATOMIC_LONG));
        var replayed = new CpStructuresStateMachine();
        for (int i = 0; i < log.size(); i++) replayed.apply(i + 1, times.get(i), log.get(i));
        assertArrayEquals(machine.snapshot(), replayed.snapshot());
    }

    @Test
    void aDestructionOfAnUnknownKindIsRefusedBeforeTheLog() {
        Out command = CpStructuresProtocol.sessionCommand(DESTROY, 1, SECRET, 1, 1);
        byte[] bytes = command.writeString("n").writeByte(99).toBytes();
        assertThrows(IllegalArgumentException.class, () -> machine.check(bytes));
    }
}
