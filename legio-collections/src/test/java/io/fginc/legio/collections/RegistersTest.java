package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.collections.Replicas.Change;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** The deadlines of a replicated map, one member at a time, on a clock the test sets. */
class RegistersTest {
    private static final long T = 1_000_000;
    private static final ByteBuffer KEY = bytes("key");
    private static final long FORGOTTEN = Registers.RETENTION_MILLIS + Registers.DROP_DELAY_MILLIS;

    /** One member: what it holds, and what it saw expire. */
    private static final class Copy {
        final List<String> expired = new ArrayList<>();
        final List<String> changes = new ArrayList<>();
        final Registers registers = new Registers("map/m", (key, type, before, after) -> {
            changes.add(type + " " + (before == null ? "" : text(before)) + ">" + (after == null ? "" : text(after)));
            if (type == EntryEvent.Type.EXPIRED) expired.add(text(key.array()) + "=" + text(before));
        });

        Change write(String value, long at, long ttl) {
            return write(value, at, ttl, "w");
        }

        Change write(String value, long at, long ttl, String writer) {
            return registers.write(KEY, "", version(value, at, ttl, writer), at);
        }

        String read(long now) {
            Versioned live = registers.live(KEY, now);
            return live == null ? null : text(live.value());
        }

        void sweep(long now) {
            while (registers.expire(now, 1)) {}
        }
    }

    private static ByteBuffer bytes(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** {@code null} removes; a {@code ttl} of 0 never expires. */
    private static Versioned version(String value, long at, long ttl, String writer) {
        return new Versioned(
                value == null ? null : bytes(value).array(),
                at << 16,
                writer,
                ttl == 0 ? Expiry.NONE : new Expiry(at + ttl, 0));
    }

    private static List<Change> contents(Copy copy) {
        BitSet all = new BitSet();
        all.set(0, Replicas.BUCKETS);
        return copy.registers.contents(all);
    }

    private static void assertSameParts(Copy a, Copy b, long horizon) {
        var left = a.registers.parts(horizon);
        var right = b.registers.parts(horizon);
        assertArrayEquals(left.counts(), right.counts());
        assertArrayEquals(left.hashes(), right.hashes());
    }

    @Test
    void aValueIsVisibleUntilItsDeadlineThenItsMemoryIsGivenBack() {
        var a = new Copy();
        a.write("v", T, 100);
        assertEquals("v", a.read(T + 99));
        assertNull(a.read(T + 100));
        assertEquals(0, a.registers.size(T + 100));
        assertTrue(a.registers.entries(T + 100).isEmpty());

        a.sweep(T + 100);
        assertNull(a.registers.get(KEY, "").value());
        a.sweep(T + 100 + FORGOTTEN - 1);
        assertEquals(1, a.registers.held());
        a.sweep(T + 100 + FORGOTTEN);
        assertEquals(0, a.registers.held());
        assertNull(a.registers.get(KEY, ""));
    }

    @Test
    void aSweepStopsAtItsLimitAndLeavesWhatIsNotDue() {
        var a = new Copy();
        for (int i = 0; i < 10; i++)
            a.registers.write(bytes("k" + i), "", version("v", T, i < 7 ? 100 : 1_000, "w"), T);
        assertTrue(a.registers.expire(T + 100, 3));
        assertEquals(3, a.expired.size());
        assertTrue(a.registers.expire(T + 100, 3));
        assertFalse(a.registers.expire(T + 100, 3));
        assertEquals(7, a.expired.size());
        assertEquals(3, a.registers.size(T + 100));
    }

    @Test
    void theMarkerOfAKeyThatOnceHadAPermanentValueStaysAndHidesIt() {
        var a = new Copy();
        Change permanent = a.write("old", T, 0);
        a.write("v", T + 1, 100);
        a.sweep(T + 101 + 100 * FORGOTTEN);
        assertEquals(1, a.registers.held());
        a.registers.merge(permanent, T + 101 + 100 * FORGOTTEN);
        assertNull(a.read(T + 101 + 100 * FORGOTTEN));
    }

    @Test
    void theMarkerOutlivesALongerDeadlineItReplaced() {
        var a = new Copy();
        Change longer = a.write("long", T, 100 * FORGOTTEN);
        a.write("short", T + 1, 100);
        long now = T + 99 * FORGOTTEN;
        a.sweep(now);
        a.registers.merge(longer, now);
        assertNull(a.read(now));
        a.sweep(T + 101 * FORGOTTEN);
        assertEquals(0, a.registers.held());
        a.registers.merge(longer, T + 101 * FORGOTTEN);
        assertNull(a.read(T + 101 * FORGOTTEN));
    }

    @Test
    void aRemovalIsForgottenOnlyWhenAllItHidHadADeadline() {
        var a = new Copy();
        a.write("v", T, 100);
        a.write(null, T + 10, 0);
        a.sweep(T + 100 + FORGOTTEN);
        assertEquals(0, a.registers.held());

        var b = new Copy();
        b.write("v", T, 0);
        b.write(null, T + 10, 0);
        b.sweep(T + 100 * FORGOTTEN);
        assertEquals(1, b.registers.held());

        // The value removed may exist on a member this one has not heard of yet.
        var c = new Copy();
        c.write(null, T, 0);
        c.sweep(T + 100 * FORGOTTEN);
        assertEquals(1, c.registers.held());
    }

    @Test
    void aPlainWriteRemovesTheDeadlineAndALaterDeadlineReplacesIt() {
        var a = new Copy();
        a.write("v", T, 100);
        a.write("kept", T + 50, 0);
        a.sweep(T + FORGOTTEN * 2);
        assertEquals("kept", a.read(T + FORGOTTEN * 2));

        var b = new Copy();
        b.write("v", T, 100);
        b.write("again", T + 50, 100);
        b.sweep(T + 149);
        assertEquals("again", b.read(T + 149));
        assertNull(b.read(T + 150));
        b.sweep(T + 150);
        assertEquals(List.of("key=again"), b.expired);
    }

    @Test
    void anExpiredValueArrivingLateNeverShows() {
        var a = new Copy();
        Change write = a.write("v", T, 100);
        long[] arrivals = {T + 100, T + 100 + FORGOTTEN - 1, T + 100 + FORGOTTEN, T + 100 * FORGOTTEN};
        for (long now : arrivals) {
            var b = new Copy();
            b.registers.merge(write, now);
            assertNull(b.read(now));
            assertEquals(now < T + 100 + FORGOTTEN ? 1 : 0, b.registers.held());
            assertTrue(b.expired.isEmpty(), "it was never visible there");
        }
    }

    @Test
    void aRewriteMadeAfterTheExpiryWinsInAnyOrder() {
        for (boolean rewriteFirst : new boolean[] {false, true}) {
            var a = new Copy();
            Change first = a.write("v", T, 100);
            a.sweep(T + 100);
            Change marker = contents(a).getFirst();
            Change rewrite = a.write("new", T + 100, 0);

            var b = new Copy();
            for (Change c : rewriteFirst ? List.of(rewrite, first, marker) : List.of(first, marker, rewrite))
                b.registers.merge(c, T + 100);
            assertEquals("new", b.read(T + 100 * FORGOTTEN));
            assertSameParts(a, b, T + 100);
        }
    }

    @Test
    void eachMemberTellsOfAnExpiryOnceWithTheValueItShowed() {
        var a = new Copy();
        Change write = a.write("v", T, 100);
        var b = new Copy();
        b.registers.merge(write, T);

        // Overwritten after the deadline, before any sweep: the value expired first.
        a.write("w", T + 200, 100);
        assertEquals(List.of("key=v"), a.expired);
        a.sweep(T + 250);
        assertEquals(List.of("key=v"), a.expired);
        a.sweep(T + 300 + FORGOTTEN);
        assertEquals(List.of("key=v", "key=w"), a.expired);

        // The marker of a member whose clock is ahead changes nothing before this one's own deadline.
        var ahead = new Copy();
        ahead.registers.merge(write, T);
        ahead.sweep(T + 100);
        b.registers.merge(contents(ahead).getFirst(), T + 50);
        assertEquals("v", b.read(T + 50));
        b.sweep(T + 100);
        b.sweep(T + 100 + FORGOTTEN);
        assertEquals(List.of("key=v"), b.expired);

        // Overwritten or removed in time: no expiry.
        var c = new Copy();
        c.write("v", T, 100);
        c.write("w", T + 50, 100);
        c.write(null, T + 60, 0);
        c.sweep(T + 100 * FORGOTTEN);
        assertTrue(c.expired.isEmpty());

        // A later value that expired on its way ends the one shown here.
        var d = new Copy();
        d.write("shown", T, 0);
        d.registers.merge(new Change(write.slot(), version("late", T + 1, 100, "w"), 0), T + 500);
        assertNull(d.read(T + 500));
        assertEquals(List.of("key=shown"), d.expired);
    }

    @Test
    void onlyWhatTheReadersOfThisCopySeeChangeIsTold() {
        var a = new Copy();
        Change first = a.write("1", T, 0);
        Change second = a.write("2", T + 1, 0);
        a.write("2", T + 2, 0);
        Change removal = a.write(null, T + 3, 0);
        a.write(null, T + 4, 0);
        a.write("3", T + 5, 100);
        a.write("4", T + 200, 0);
        assertEquals(List.of("ADDED >1", "UPDATED 1>2", "REMOVED 2>", "ADDED >3", "EXPIRED 3>", "ADDED >4"), a.changes);

        // Received late, twice or out of order, an older version shows nothing.
        var b = new Copy();
        for (Change c : List.of(second, first, second, removal, second, removal)) b.registers.merge(c, T + 10);
        assertEquals(List.of("ADDED >2", "REMOVED 2>"), b.changes);
    }

    @Test
    void membersThatExpireOrForgetApartHoldTheSameParts() {
        var a = new Copy();
        var b = new Copy();
        for (int i = 0; i < 50; i++) {
            Change c = a.registers.write(bytes("k" + i), "", version("v" + i, T, 100 + i, "w"), T);
            b.registers.merge(c, T);
        }
        a.sweep(T + 120);
        assertSameParts(a, b, T + 120);
        a.sweep(T + 100 + FORGOTTEN + 20);
        assertTrue(a.registers.held() < b.registers.held());
        // Whichever clock counts, as long as it is not further behind than the drop delay.
        for (long horizon = T + 100 + Registers.RETENTION_MILLIS + 20; horizon < T + FORGOTTEN * 2; horizon += 10_000)
            assertSameParts(a, b, horizon);
    }

    /** Each change starts from where the one before ended, and the last one ends on what is shown. */
    private static void assertChangesFollowOneAnother(Copy copy, long now, String message) {
        String shown = "";
        for (String change : copy.changes) {
            String[] sides = change.substring(change.indexOf(' ') + 1).split(">", -1);
            assertEquals(shown, sides[0], message + " " + copy.changes);
            assertNotEquals(sides[0], sides[1], message);
            shown = sides[1];
        }
        String read = copy.read(now);
        assertEquals(read == null ? "" : read, shown, message + " " + copy.changes);
    }

    /** Random writes delivered to three members in any order, doubled, at any time: the same end for all. */
    @Test
    void copiesConvergeWhateverTheOrderAndTheTimeOfTheDeliveries() {
        for (int seed = 0; seed < 2_000; seed++) {
            Random random = new Random(seed);
            List<Change> writes = new ArrayList<>();
            List<Copy> writers = List.of(new Copy(), new Copy(), new Copy());
            long now = T;
            for (int i = 0; i < 6; i++) {
                now += random.nextInt(1, 100);
                int w = random.nextInt(writers.size());
                long ttl = random.nextInt(3) == 0 ? 0 : random.nextInt(1, 300);
                String value = random.nextInt(4) == 0 ? null : "v" + i;
                writes.add(writers.get(w).write(value, now, value == null ? 0 : ttl, "w" + w));
                if (random.nextBoolean() && !writes.isEmpty())
                    writers.get(random.nextInt(writers.size()))
                            .registers
                            .merge(writes.get(random.nextInt(writes.size())), now);
            }
            Versioned last = writes.stream()
                    .map(Change::version)
                    .reduce((x, y) -> y.supersedes(x) ? y : x)
                    .orElseThrow();
            List<Copy> copies = List.of(new Copy(), new Copy(), new Copy());
            long end = 0;
            for (Copy copy : copies) {
                List<Change> deliveries = new ArrayList<>(writes);
                deliveries.addAll(writes.subList(0, random.nextInt(writes.size())));
                Collections.shuffle(deliveries, random);
                long at = now;
                for (Change c : deliveries) {
                    copy.registers.merge(c, at);
                    if (random.nextBoolean()) copy.sweep(at);
                    at += random.nextInt(60);
                }
                end = Math.max(end, at);
            }
            // One exchange of what each holds, as the repairs do.
            for (Copy from : copies) for (Copy to : copies) for (Change c : contents(from)) to.registers.merge(c, end);
            for (Copy copy : copies) {
                String expected = last.removed() || last.expiry().ttlExpired(end) ? null : text(last.value());
                assertEquals(expected, copy.read(end), "seed " + seed);
                assertSameParts(copies.getFirst(), copy, end);
            }
            for (Copy copy : copies) {
                copy.sweep(end + 10 * FORGOTTEN);
                assertChangesFollowOneAnother(copy, end + 10 * FORGOTTEN, "seed " + seed);
                assertSameParts(copies.getFirst(), copy, end + 10 * FORGOTTEN);
            }
        }
    }

    @Test
    void deadlinesSurviveTheMessageThatCarriesThem() throws Exception {
        var a = new Copy();
        a.write("old", T, 0);
        Change permanentBelow = a.write("v", T + 1, 100);
        var b = new Copy();
        Change alone = b.write("v", T, 100);
        Change removal = b.write(null, T + 1, 0);
        b.write("v", T + 2, 100);
        b.sweep(T + 102);
        Change marker = contents(b).getFirst();

        var sent = new Replicas.Batch(List.of(permanentBelow, alone, removal, marker));
        var received = Codec.decodeExact(Codec.encode(sent), Replicas.Batch::read);
        assertEquals(4, received.changes().size());
        for (int i = 0; i < 4; i++) {
            Change before = sent.changes().get(i);
            Change after = received.changes().get(i);
            assertEquals(before.hiddenUntil(), after.hiddenUntil());
            assertEquals(before.version().expiry(), after.version().expiry());
            assertTrue(Arrays.equals(before.version().value(), after.version().value()));
        }
        assertEquals(Registers.NEVER, received.changes().getFirst().hiddenUntil());
        assertNull(received.changes().get(3).version().value());
        assertNotNull(received.changes().get(1).version().value());

        // Only a map register may have a deadline.
        var forged = new Replicas.Batch(
                List.of(new Change(new Replicas.Slot("set/s", KEY, "owner"), version("v", T, 100, "w"), 0)));
        assertThrows(RuntimeException.class, () -> Codec.decodeExact(Codec.encode(forged), Replicas.Batch::read));
    }

    private static Versioned destruction(long at) {
        return new Versioned(null, at << 16, "d");
    }

    @Test
    void aDestructionRemovesWhatPrecedesItAndRefusesItLater() {
        var a = new Copy();
        var old = a.write("old", T, 0);
        var change = a.registers.raise(destruction(T + 10), T + 10);
        assertNull(a.read(T + 11));
        assertEquals(1, a.registers.held(), "the destruction alone, no marker per key");
        assertEquals("REMOVED old>", a.changes.getLast());
        a.registers.merge(old, T + 12);
        assertNull(a.read(T + 12), "a late change of before the destruction");
        a.write("new", T + 13, 0);
        assertNull(a.registers.raise(destruction(T + 5), T + 14), "an earlier destruction changes nothing");
        assertNull(a.registers.raise(destruction(T + 10), T + 14), "nor does the same one");
        assertEquals("new", a.read(T + 14));

        var b = new Copy();
        b.registers.merge(old, T + 15);
        b.registers.merge(change, T + 15);
        assertNull(b.read(T + 15));
    }

    @Test
    void copiesAgreeWhateverTheOrderTheyLearnOfTheDestruction() {
        var a = new Copy();
        var b = new Copy();
        a.write("old", T, 0);
        a.registers.raise(destruction(T + 10), T + 10);
        a.write("new", T + 20, 0);
        for (Change change : contents(a).reversed()) b.registers.merge(change, T + 30);
        b.registers.merge(a.registers.contents(all()).getFirst(), T + 30);
        assertSameParts(a, b, T + 30);
        assertEquals("new", b.read(T + 30));
        var empty = new Copy();
        empty.registers.raise(destruction(T + 10), T + 10);
        var never = new Copy();
        assertFalse(
                java.util.Arrays.equals(
                        empty.registers.parts(T).hashes(),
                        never.registers.parts(T).hashes()),
                "a copy that ignores a destruction is found by comparison");
    }

    private static BitSet all() {
        BitSet all = new BitSet();
        all.set(0, Replicas.BUCKETS);
        return all;
    }

    @Test
    void theTotalOfAProcessThatIgnoresTheDestructionIsNotCounted() {
        var total = new Registers(Counter.PREFIX + "c", (key, type, before, after) -> {});
        String before = total.owner("p");
        assertFalse(total.gone(before));
        total.raise(destruction(T), T);
        assertTrue(total.gone(before));
        // Published again with a later date by a member that has not learned of the destruction.
        total.merge(
                new Change(new Replicas.Slot(Counter.PREFIX + "c", KEY, before), version("9", T + 50, 0, "p"), 0),
                T + 50);
        assertFalse(total.holds());
        String after = total.owner("p");
        assertFalse(total.gone(after));
        total.merge(
                new Change(new Replicas.Slot(Counter.PREFIX + "c", KEY, after), version("1", T + 60, 0, "p"), 0),
                T + 60);
        assertTrue(total.holds());
        total.raise(destruction(T + 70), T + 70);
        assertTrue(total.gone(after), "a second destruction");
    }
}
