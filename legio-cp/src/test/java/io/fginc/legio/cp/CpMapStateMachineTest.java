package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.cp.CpMapProtocol.In;
import io.fginc.legio.cp.CpMapProtocol.Out;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** The CP map state machine alone: versions, atomic transactions, idempotent ids, snapshots. */
class CpMapStateMachineTest {

    private final CpMapStateMachine machine = new CpMapStateMachine();
    private long index;

    private static byte[] b(String s) {
        return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
    }

    private static String s(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    /** A transaction command; versions, expected and writes are keyed "map/key". */
    private static byte[] tx(
            String id, Map<String, Long> versions, Map<String, String> expected, Map<String, String> writes) {
        return tx(id, false, versions, expected, writes);
    }

    private static byte[] tx(
            String id,
            boolean resent,
            Map<String, Long> versions,
            Map<String, String> expected,
            Map<String, String> writes) {
        Out out = new Out().writeByte(CpMapProtocol.TRANSACTION).writeString(id).writeBoolean(resent);
        out.writeInt(versions.size());
        versions.forEach((k, v) -> ref(out, k).writeLong(v));
        out.writeInt(expected.size());
        expected.forEach((k, v) -> ref(out, k).writeBytes(b(v)));
        out.writeInt(writes.size());
        writes.forEach((k, v) -> ref(out, k).writeBytes(b(v)));
        return out.writeBoolean(true).toByteArray();
    }

    private static Out ref(Out out, String ref) {
        int slash = ref.indexOf('/');
        return out.writeString(ref.substring(0, slash)).writeBytes(b(ref.substring(slash + 1)));
    }

    private static Map<String, String> writes(String... pairs) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            m.put(pairs[i], pairs[i + 1]);
        }
        return m;
    }

    private byte[] apply(byte[] command) {
        return machine.apply(++index, index * 10, command);
    }

    /** Applies and returns: null on conflict, else the values replaced. */
    private List<String> commit(byte[] command) {
        In in = new In(apply(command));
        if (in.readByte() == CpMapProtocol.CONFLICT) {
            return null;
        }
        int n = in.readInt();
        List<String> previous = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            previous.add(s(in.readBytes()));
        }
        return previous;
    }

    private record Read(String value, long version) {}

    private Read read(String ref) {
        Out out = new Out().writeByte(CpMapProtocol.READ).writeInt(1);
        In in = new In(machine.query(ref(out, ref).toByteArray()));
        assertEquals(1, in.readInt());
        return new Read(s(in.readBytes()), in.readLong());
    }

    private int size(CpMapStateMachine m, String map) {
        return new In(m.query(
                        new Out().writeByte(CpMapProtocol.SIZE).writeString(map).toByteArray()))
                .readInt();
    }

    @Test
    void aKeyIsVersionedByTheIndexThatWroteIt() {
        assertEquals(new Read(null, 0), read("m/a"));
        assertEquals(
                java.util.Collections.singletonList(null), commit(tx("t1", Map.of(), Map.of(), writes("m/a", "1"))));
        assertEquals(new Read("1", 1), read("m/a"));
        assertEquals(List.of("1"), commit(tx("t2", Map.of(), Map.of(), writes("m/a", "2"))));
        assertEquals(new Read("2", 2), read("m/a"));
        assertEquals(List.of("2"), commit(tx("t3", Map.of(), Map.of(), writes("m/a", null))));
        assertEquals(new Read(null, 0), read("m/a"));
        assertEquals(0, size(machine, "m"));
    }

    @Test
    void aTransactionAppliesAllItsWritesWhenItsReadsAreUnchanged() {
        commit(tx("init", Map.of(), Map.of(), writes("acc/a", "100", "acc/b", "0")));
        long va = read("acc/a").version();
        long vb = read("acc/b").version();
        List<String> previous =
                commit(tx("move", Map.of("acc/a", va, "acc/b", vb), Map.of(), writes("acc/a", "90", "acc/b", "10")));
        assertEquals(List.of("100", "0"), previous);
        assertEquals("90", read("acc/a").value());
        assertEquals("10", read("acc/b").value());
    }

    @Test
    void aTransactionAppliesNothingWhenOneReadChanged() {
        commit(tx("init", Map.of(), Map.of(), writes("acc/a", "100", "acc/b", "0")));
        long va = read("acc/a").version();
        long vb = read("acc/b").version();
        commit(tx("other", Map.of(), Map.of(), writes("acc/b", "5")));
        assertNull(
                commit(tx("move", Map.of("acc/a", va, "acc/b", vb), Map.of(), writes("acc/a", "90", "acc/b", "10"))));
        assertEquals("100", read("acc/a").value());
        assertEquals("5", read("acc/b").value());
    }

    @Test
    void anAbsentKeyReadAsAbsentMustStillBeAbsent() {
        assertNull(read("m/k").value());
        commit(tx("other", Map.of(), Map.of(), writes("m/k", "x")));
        assertNull(commit(tx("create", Map.of("m/k", 0L), Map.of(), writes("m/k", "mine"))));
        assertEquals("x", read("m/k").value());
        commit(tx("gone", Map.of(), Map.of(), writes("m/k", null)));
        assertNotNull(commit(tx("create2", Map.of("m/k", 0L), Map.of(), writes("m/k", "mine"))), "absent again");
        assertEquals("mine", read("m/k").value());
    }

    @Test
    void expectedValuesActAsCompareAndSet() {
        commit(tx("init", Map.of(), Map.of(), writes("m/k", "1")));
        assertNull(commit(tx("cas1", Map.of(), Map.of("m/k", "2"), writes("m/k", "3"))));
        assertEquals("1", read("m/k").value());
        assertNotNull(commit(tx("cas2", Map.of(), Map.of("m/k", "1"), writes("m/k", "3"))));
        assertEquals("3", read("m/k").value());
        Map<String, String> absent = new LinkedHashMap<>();
        absent.put("m/new", null);
        assertNotNull(commit(tx("cas3", Map.of(), absent, writes("m/new", "n"))));
        assertNull(commit(tx("cas4", Map.of(), absent, writes("m/new", "again"))));
        assertEquals("n", read("m/new").value());
    }

    @Test
    void aTransactionSpansMaps() {
        commit(tx("init", Map.of(), Map.of(), writes("stock/apple", "3")));
        long v = read("stock/apple").version();
        assertNotNull(commit(
                tx("order", Map.of("stock/apple", v), Map.of(), writes("stock/apple", "2", "orders/o1", "apple"))));
        assertEquals("2", read("stock/apple").value());
        assertEquals("apple", read("orders/o1").value());
    }

    @Test
    void aRetriedTransactionIsAppliedOnceAndAnsweredTheSame() {
        commit(tx("init", Map.of(), Map.of(), writes("m/n", "0")));
        long v = read("m/n").version();
        byte[] increment = tx("inc", Map.of("m/n", v), Map.of(), writes("m/n", "1"));
        byte[] first = apply(increment);
        commit(tx("later", Map.of(), Map.of(), writes("m/n", "7")));
        byte[] again = apply(increment);
        assertArrayEquals(first, again, "the same answer, not a conflict");
        assertEquals("7", read("m/n").value(), "not applied twice");

        byte[] conflicting = tx("stale", Map.of("m/n", v), Map.of(), writes("m/n", "99"));
        byte[] refused = apply(conflicting);
        assertEquals(CpMapProtocol.CONFLICT, refused[0]);
        assertArrayEquals(refused, apply(conflicting));
    }

    @Test
    void answersAreForgottenAfterTheRetention() {
        byte[] put = tx("p", Map.of(), Map.of(), writes("m/k", "1"));
        machine.apply(1, 0, put);
        machine.apply(2, CpMapStateMachine.DONE_RETENTION_MILLIS, tx("q", Map.of(), Map.of(), writes("m/j", "1")));
        assertTrue(machine.snapshot().length > 0);
        machine.apply(3, CpMapStateMachine.DONE_RETENTION_MILLIS + 1, tx("r", Map.of(), Map.of(), writes("m/k", "2")));
        // "p" is gone: applying it again writes again.
        machine.apply(4, CpMapStateMachine.DONE_RETENTION_MILLIS + 2, put);
        assertEquals("1", read("m/k").value());
    }

    @Test
    void theAnswersKeptStayWithinTheirBytesAndARetryOfAForgottenOneIsUnknown() {
        String big = "x".repeat(10 * 1024);
        int puts = 1_000;
        for (int i = 1; i <= puts; i++) {
            machine.apply(i, 1_000_000 + i, tx("put-" + i, Map.of(), Map.of(), writes("m/k", big + i)));
        }
        int snapshot = machine.snapshot().length;
        assertTrue(
                snapshot < CpMapStateMachine.MAX_DONE_BYTES + 2 * big.length() + 1024,
                "one key and at most the bounded answers: " + snapshot + " bytes");
        assertTrue(machine.answersKept() < puts, "the oldest answers were forgotten early");
        long time = 1_000_000 + puts + 1;
        // the first put's answer is forgotten: sent again, it may have applied, so it applies nothing
        byte[] unknown = machine.apply(puts + 1, time, tx("put-1", true, Map.of(), Map.of(), writes("m/k", "again")));
        assertEquals(CpMapProtocol.UNKNOWN, unknown[0]);
        assertEquals(big + puts, read("m/k").value(), "nothing written");
        // the last put's answer is still known: sent again, it gets it
        byte[] known =
                machine.apply(puts + 2, time, tx("put-" + puts, true, Map.of(), Map.of(), writes("m/k", big + puts)));
        In in = new In(known);
        assertEquals(CpMapProtocol.COMMITTED, in.readByte());
        assertEquals(1, in.readInt());
        assertEquals(big + (puts - 1), s(in.readBytes()), "the first answer, not a second write");
        // a first attempt applies as ever
        assertNotNull(commit(tx("fresh", Map.of(), Map.of(), writes("m/k", "1"))));
        // the snapshot keeps what was forgotten
        CpMapStateMachine restored = new CpMapStateMachine();
        restored.restore(machine.snapshot());
        assertEquals(
                CpMapProtocol.UNKNOWN,
                restored.apply(puts + 4, time, tx("put-2", true, Map.of(), Map.of(), writes("m/k", "again")))[0]);
        // once the retention of what was forgotten has passed, a retry applies again
        assertEquals(
                CpMapProtocol.COMMITTED,
                restored.apply(
                                puts + 5,
                                time + CpMapStateMachine.DONE_RETENTION_MILLIS + 1,
                                tx("put-3", true, Map.of(), Map.of(), writes("m/k", "late")))[0]);
    }

    @Test
    void theAnswersKeptAreBoundedInNumber() {
        int puts = CpMapStateMachine.MAX_DONE + 500;
        for (int i = 1; i <= puts; i++) {
            machine.apply(i, i, tx("p" + i, Map.of(), Map.of(), writes("m/k", "v")));
        }
        assertEquals(CpMapStateMachine.MAX_DONE, machine.answersKept());
    }

    @Test
    void capturedMapsAndAnswersSurviveReplacementRemovalAndExpiry() {
        apply(tx("one", Map.of(), Map.of(), writes("m/a", "a", "m/b", "b", "n/x", "x")));
        apply(tx("two", Map.of(), Map.of(), writes("m/a", "new a")));
        byte[] expected = machine.snapshot();
        var captured = machine.captureSnapshot();

        machine.apply(
                ++index,
                CpMapStateMachine.DONE_RETENTION_MILLIS + 100,
                tx("three", Map.of(), Map.of(), writes("m/a", "changed", "m/b", null, "n/x", null)));
        assertEquals(1, machine.answersKept());
        assertArrayEquals(expected, captured.get());
    }

    @Test
    void snapshotAndRestoreGiveTheSameStateAndAnswers() {
        Random random = new Random(42);
        CpMapStateMachine other = new CpMapStateMachine();
        for (int i = 0; i < 300; i++) {
            String key = "m" + random.nextInt(3) + "/k" + random.nextInt(20);
            String value = random.nextInt(5) == 0 ? null : Integer.toString(i);
            byte[] command = tx("t" + i, Map.of(), Map.of(), writes(key, value));
            apply(command);
            if (i == 150) {
                other.restore(machine.snapshot());
                assertArrayEquals(machine.snapshot(), other.snapshot());
            } else if (i > 150) {
                other.apply(index, index * 10, command);
            }
        }
        assertArrayEquals(machine.snapshot(), other.snapshot());
        CpMapStateMachine restored = new CpMapStateMachine();
        restored.restore(machine.snapshot());
        assertArrayEquals(machine.snapshot(), restored.snapshot());
        for (int m = 0; m < 3; m++) {
            assertEquals(size(machine, "m" + m), size(restored, "m" + m));
        }
        // A retried command answered from the restored answers, not applied again.
        byte[] retried = tx("t10", Map.of(), Map.of(), writes("m0/k0", "late"));
        assertArrayEquals(machine.apply(++index, index * 10, retried), restored.apply(index, index * 10, retried));
        assertArrayEquals(machine.snapshot(), restored.snapshot());
    }

    @Test
    void keysAreListedInTheOrderOfTheirBytes() {
        commit(tx("1", Map.of(), Map.of(), writes("m/b", "1", "m/a", "1", "m/c", "1", "n/z", "1")));
        In in = new In(machine.query(
                new Out().writeByte(CpMapProtocol.KEYS).writeString("m").toByteArray()));
        int n = in.readInt();
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            keys.add(s(in.readBytes()));
        }
        assertEquals(List.of("a", "b", "c"), keys);
        assertEquals(3, size(machine, "m"));
        assertEquals(0, size(machine, "none"));
    }

    /** The command of a {@code putIfAbsent}. */
    private static byte[] insert(String id, boolean resent, String ref, String value) {
        return tx(id, resent, Map.of(), Collections.singletonMap(ref, null), writes(ref, value));
    }

    /** What a {@code putIfAbsent} is answered: null when it created the key, else the value present. */
    private static String present(byte[] answer) {
        In in = new In(answer);
        boolean created = in.readByte() == CpMapProtocol.COMMITTED;
        assertEquals(1, in.readInt());
        String value = s(in.readBytes());
        in.end();
        assertEquals(created, value == null);
        return value;
    }

    @Test
    void aRefusedInsertionAnswersTheValuePresentWhenItApplied() {
        assertNull(present(apply(insert("one", false, "m/k", "1"))));
        long version = read("m/k").version();
        assertEquals("1", present(apply(insert("two", false, "m/k", "2"))));
        assertEquals(new Read("1", version), read("m/k"), "neither the value nor the version changed");
        commit(tx("later", Map.of(), Map.of(), writes("m/k", "3")));
        assertNull(present(apply(insert("one", true, "m/k", "1"))), "sent again: it did create the key");
        assertEquals("1", present(apply(insert("two", true, "m/k", "2"))), "sent again: what it found then");
        assertEquals("3", read("m/k").value());
        commit(tx("gone", Map.of(), Map.of(), writes("m/k", null)));
        assertNull(present(apply(insert("three", false, "m/k", "4"))), "a removed key is absent");
    }

    @Test
    void anInsertionSentAgainAfterItsAnswerWasForgottenIsUnknownNotPresent() {
        assertNull(present(machine.apply(1, 1, insert("mine", false, "m/k", "1"))));
        for (int i = 2; i <= CpMapStateMachine.MAX_DONE + 1; i++) {
            machine.apply(i, i, tx("other-" + i, Map.of(), Map.of(), writes("m/other", "v")));
        }
        int next = CpMapStateMachine.MAX_DONE + 2;
        assertArrayEquals(
                new byte[] {CpMapProtocol.UNKNOWN}, machine.apply(next, next, insert("mine", true, "m/k", "1")));
        assertEquals(new Read("1", 1), read("m/k"));
    }

    @Test
    void aWriteThatAsksForNoValueIsAnsweredByItsStatusAlone() {
        CpMaps.Key key = new CpMaps.Key("m", b("k"));
        for (String value : Arrays.asList("x".repeat(10_000), "y", null)) {
            byte[] write = CpMaps.transaction(
                    "w" + index, false, Map.of(), Map.of(), List.of(new CpMaps.Write(key, b(value))), false);
            assertArrayEquals(new byte[] {CpMapProtocol.COMMITTED}, apply(write));
            assertEquals(value, read("m/k").value());
        }
    }

    /**
     * {@code maps-0.9.0.txt} was written by Legio 0.9.0: the time, the bytes and the answer of each
     * command of a log, then the snapshot after the last one.
     */
    @Test
    void aLogAndASnapshotOfLegio090StillLoad() throws Exception {
        CpMapStateMachine restored = new CpMapStateMachine();
        try (var in = new BufferedReader(new InputStreamReader(
                CpMapStateMachineTest.class.getResourceAsStream("maps-0.9.0.txt"), StandardCharsets.UTF_8))) {
            for (String line : in.lines().toList()) {
                String[] parts = line.split(" ");
                byte[] bytes = HexFormat.of().parseHex(parts[1]);
                if (parts[0].equals("snapshot")) {
                    restored.restore(bytes);
                    assertArrayEquals(bytes, restored.snapshot(), "written back as it was");
                    assertArrayEquals(bytes, machine.snapshot(), "the log gives the same state");
                } else {
                    machine.check(bytes);
                    byte[] answer = machine.apply(++index, Long.parseLong(parts[0]), bytes);
                    assertArrayEquals(HexFormat.of().parseHex(parts[2]), answer, "command " + index);
                }
            }
        }
        for (CpMapStateMachine m : List.of(machine, restored)) {
            assertEquals("5", present(m.apply(index + 1, 1100, insert("new-1", false, "m/a", "9"))));
            assertNull(present(m.apply(index + 2, 1110, insert("new-2", false, "m/b", "9"))));
            assertEquals(3, size(m, "m"));
        }
        assertArrayEquals(machine.snapshot(), restored.snapshot());
    }

    @Test
    void validationTellsWhetherVersionsAreCurrent() {
        commit(tx("1", Map.of(), Map.of(), writes("m/a", "1")));
        long v = read("m/a").version();
        Out ok = new Out().writeByte(CpMapProtocol.VALIDATE).writeInt(2);
        ref(ok, "m/a").writeLong(v);
        ref(ok, "m/b").writeLong(0);
        assertTrue(new In(machine.query(ok.toByteArray())).readBoolean());
        commit(tx("2", Map.of(), Map.of(), writes("m/b", "1")));
        assertFalse(new In(machine.query(ok.toByteArray())).readBoolean());
    }

    @Test
    void unknownCommandsAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> machine.apply(1, 0, new byte[] {99}));
        assertThrows(IllegalArgumentException.class, () -> machine.query(new byte[] {99}));
    }

    @Test
    void checkAcceptsWholeCommandsOnlyAndApplyFollowsIt() {
        byte[] valid = tx("c", Map.of("m/a", 3L), Map.of("m/b", "x"), writes("m/c", "1", "m/d", null));
        machine.check(valid);
        for (int length = 0; length < valid.length; length++) {
            byte[] cut = java.util.Arrays.copyOf(valid, length);
            assertThrows(RuntimeException.class, () -> machine.check(cut), "cut at " + length);
        }
        byte[] longer = java.util.Arrays.copyOf(valid, valid.length + 1);
        assertThrows(IllegalArgumentException.class, () -> machine.check(longer));
        assertThrows(IllegalArgumentException.class, () -> machine.check(new byte[] {(byte) 0x7F}));
        // a count or a length far beyond the command is refused before anything is sized by it
        byte[] huge = new Out()
                .writeByte(CpMapProtocol.TRANSACTION)
                .writeString("h")
                .writeBoolean(false)
                .writeInt(0)
                .writeInt(0)
                .writeInt(Integer.MAX_VALUE)
                .toByteArray();
        assertThrows(IllegalArgumentException.class, () -> machine.check(huge));
        byte[] longKey = new Out()
                .writeByte(CpMapProtocol.TRANSACTION)
                .writeString("h")
                .writeBoolean(false)
                .writeInt(0)
                .writeInt(0)
                .writeInt(1)
                .writeString("m")
                .writeInt(Integer.MAX_VALUE - 8)
                .toByteArray();
        assertThrows(IllegalArgumentException.class, () -> machine.check(longKey));
        assertEquals(CpMapProtocol.CONFLICT, apply(valid)[0], "applied: m/a is not at version 3");
    }

    @Test
    void randomBytesAreRefusedByCheckOrApplyWithoutFailing() {
        Random random = new Random(290);
        byte[] valid = tx("r", Map.of("m/a", 0L), Map.of(), writes("m/c", "1"));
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

    private static byte[] destroy(String id, boolean resent, String map) {
        return new Out()
                .writeByte(CpMapProtocol.DESTROY)
                .writeString(id)
                .writeBoolean(resent)
                .writeString(map)
                .toByteArray();
    }

    private boolean destroyed(byte[] answer) {
        In in = new In(answer);
        assertEquals(CpMapProtocol.COMMITTED, in.readByte());
        return in.readBoolean();
    }

    private List<String> maps(CpMapStateMachine machine) {
        List<String> names = new ArrayList<>();
        boolean more = true;
        while (more) {
            In in = new In(machine.query(new Out()
                    .writeByte(CpMapProtocol.MAPS)
                    .writeString(names.isEmpty() ? "" : names.getLast())
                    .writeBoolean(names.isEmpty())
                    .toByteArray()));
            more = in.readBoolean();
            for (int i = in.readCount(); i > 0; i--) names.add(in.readString());
        }
        return names;
    }

    @Test
    void aDestroyedMapIsEmptyAndTheOthersStay() {
        commit(tx("1", Map.of(), Map.of(), writes("m/a", "1", "m/b", "22", "other/a", "3")));
        assertEquals(List.of("m", "other"), maps(machine));
        In measures = new In(machine.query(
                new Out().writeByte(CpMapProtocol.MEASURES).writeString("m").toByteArray()));
        assertEquals(2, measures.readLong());
        assertEquals(5, measures.readLong(), "bytes of the keys and values");
        long read = read("m/a").version();

        assertTrue(destroyed(apply(destroy("2", false, "m"))));
        assertEquals(List.of("other"), maps(machine));
        assertNull(commit(tx("3", Map.of("m/a", read), Map.of(), writes("m/a", "9"))), "read before the destruction");
        commit(tx("4", Map.of(), Map.of(), writes("m/a", "new")));
        assertTrue(destroyed(apply(destroy("2", true, "m"))), "the first answer again");
        assertEquals("new", read("m/a").value(), "a repetition does not destroy the new map");
        assertTrue(read("m/a").version() > read, "versions never come back");

        var restored = new CpMapStateMachine();
        restored.restore(machine.snapshot());
        assertEquals(List.of("m", "other"), maps(restored));
        assertTrue(destroyed(restored.apply(++index, index * 10, destroy("2", true, "m"))));
        assertEquals(1, size(restored, "m"), "nor after a snapshot");
        assertFalse(destroyed(apply(destroy("5", false, "never"))));
    }

    @Test
    void theNamesOfManyMapsComeInPages() {
        for (int i = 0; i < 2_100; i++) commit(tx("t" + i, Map.of(), Map.of(), writes("m" + i + "/k", "v")));
        assertEquals(2_100, maps(machine).stream().distinct().count());
    }
}
