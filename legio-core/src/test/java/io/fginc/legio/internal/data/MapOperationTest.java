package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.Versioned;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.Test;

class MapOperationTest {

    private static final long WRITE_MILLIS = 1_000_000;
    private static final MapOperation.Stamp STAMP =
            new MapOperation.Stamp(HybridClock.of(WRITE_MILLIS, 4), "w", 60_000, 10_000);
    private static final byte[] V = {7};

    @Test
    void writesExpireFromThePhysicalPartOfTheirTimestamp() {
        Versioned byDefault = new MapOperation.Put(V, MapOperation.DEFAULT_TTL)
                .apply(null, STAMP)
                .written();
        assertEquals(new Expiry(WRITE_MILLIS + 60_000, 10_000), byDefault.expiry());
        Versioned explicit = new MapOperation.Set(V, 5_000).apply(null, STAMP).written();
        assertEquals(new Expiry(WRITE_MILLIS + 5_000, 10_000), explicit.expiry());
        Versioned forever =
                new MapOperation.PutIfAbsent(V, 0).apply(null, STAMP).written();
        assertEquals(new Expiry(0, 10_000), forever.expiry());
        Versioned plain = new MapOperation.Put(V, MapOperation.DEFAULT_TTL)
                .apply(null, new MapOperation.Stamp(1, "w"))
                .written();
        assertEquals(Expiry.NONE, plain.expiry());
        Versioned removed = new MapOperation.Remove().apply(explicit, STAMP).written();
        assertEquals(Expiry.NONE, removed.expiry());
    }

    @Test
    void expirationSaturatesOnlyWhenTheAbsoluteTimeWouldOverflow() {
        long boundary = Long.MAX_VALUE - WRITE_MILLIS;
        assertEquals(Long.MAX_VALUE - 1, STAMP.version(V, boundary - 1).expiry().expiresAtMillis());
        assertEquals(Long.MAX_VALUE, STAMP.version(V, boundary).expiry().expiresAtMillis());
        assertEquals(Long.MAX_VALUE, STAMP.version(V, boundary + 1).expiry().expiresAtMillis());
        assertEquals(Long.MAX_VALUE, STAMP.version(V, Long.MAX_VALUE).expiry().expiresAtMillis());
    }

    @Test
    void deleteWritesARemovalMarkerAndReturnsNoValue() {
        Versioned live = new MapOperation.Set(V, 5_000).apply(null, STAMP).written();
        MapOperation.Outcome deleted = new MapOperation.Delete().apply(live, STAMP);
        assertTrue(deleted.flag());
        assertNull(deleted.value());
        assertTrue(deleted.written().removed());
        assertEquals(Expiry.NONE, deleted.written().expiry());
        // An expired entry reaches operations as the removal marker of its version.
        MapOperation.Outcome onExpired = new MapOperation.Delete().apply(live.asRemoved(), STAMP);
        assertFalse(onExpired.flag());
        assertNull(onExpired.written());
    }

    @Test
    void everyOperationHasItsOwnCode() {
        List<MapOperation> all = List.of(
                new MapOperation.Get(),
                new MapOperation.ContainsKey(),
                new MapOperation.Put(V, 0),
                new MapOperation.PutIfAbsent(V, 0),
                new MapOperation.Set(V, 0),
                new MapOperation.Replace(V),
                new MapOperation.ReplaceIf(V, V),
                new MapOperation.ReplaceIf(V, V, 42),
                new MapOperation.Remove(),
                new MapOperation.RemoveIf(V),
                new MapOperation.Delete(),
                new MapOperation.SetTtl(1),
                new MapOperation.Evict(),
                new MapOperation.Transient(new MapOperation.Set(V, 0)),
                new MapOperation.Load(true));
        assertEquals(all.size(), all.stream().map(MapOperation::code).distinct().count());
    }

    @Test
    void conditionalReplacementKeepsTheLegacyEncodingUnlessTtlIsExplicit() throws IOException {
        var current = new MapOperation.Put(V).apply(null, STAMP).written();
        for (long ttl : new long[] {MapOperation.DEFAULT_TTL, 0, 42}) {
            var operation = new MapOperation.ReplaceIf(V, new byte[] {9}, ttl);
            var bytes = new ByteArrayOutputStream();
            operation.writeArguments(new DataOutputStream(bytes));
            var in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
            if (ttl == MapOperation.DEFAULT_TTL) {
                assertEquals(6, operation.code());
                assertArrayEquals(V, Wire.readBytes(in));
                assertArrayEquals(new byte[] {9}, Wire.readBytes(in));
            } else {
                assertEquals(13, operation.code());
                var decoded = MapOperation.read(operation.code(), in);
                assertEquals(
                        new Expiry(ttl == 0 ? 0 : WRITE_MILLIS + ttl, 10_000),
                        decoded.apply(current, STAMP).written().expiry());
                assertNull(decoded.apply(null, STAMP).written());
            }
            assertEquals(-1, in.read());
        }
    }

    @Test
    void theLimitsOfAWriteWinOverThoseOfTheMap() {
        for (MapOperation write : List.of(
                new MapOperation.Put(V, 5_000, 2_000),
                new MapOperation.PutIfAbsent(V, 5_000, 2_000),
                new MapOperation.Set(V, 5_000, 2_000))) {
            assertEquals(
                    new Expiry(WRITE_MILLIS + 5_000, 2_000),
                    write.apply(null, STAMP).written().expiry());
        }
        assertEquals(
                Expiry.NONE,
                new MapOperation.Put(V, 0, 0).apply(null, STAMP).written().expiry());
        assertEquals(
                new Expiry(WRITE_MILLIS + 60_000, 0),
                new MapOperation.Put(V, MapOperation.DEFAULT_TTL, 0)
                        .apply(null, STAMP)
                        .written()
                        .expiry());
    }

    @Test
    void aNewLifetimeKeepsTheValueAndTheIdleLimitOfTheEntry() {
        Versioned live =
                new MapOperation.Set(V, 5_000, 2_000).apply(null, STAMP).written();
        var later = new MapOperation.Stamp(HybridClock.of(WRITE_MILLIS + 1_000, 0), "other", 60_000, 10_000);
        var changed = new MapOperation.SetTtl(9_000).apply(live, later);
        assertTrue(changed.flag());
        assertNull(changed.value());
        assertArrayEquals(V, changed.written().value());
        assertEquals(later.timestamp(), changed.written().timestamp());
        assertEquals("other", changed.written().writer());
        assertEquals(new Expiry(WRITE_MILLIS + 10_000, 2_000), changed.written().expiry());
        // Zero is no lifetime at all, not the map's.
        assertEquals(
                new Expiry(0, 2_000),
                new MapOperation.SetTtl(0).apply(live, later).written().expiry());
        assertFalse(new MapOperation.SetTtl(0).changesValue());
        for (Versioned absent : new Versioned[] {null, live.asRemoved()}) {
            var refused = new MapOperation.SetTtl(9_000).apply(absent, later);
            assertFalse(refused.flag());
            assertNull(refused.written());
        }
    }

    @Test
    void theLimitsOfAWriteTravelWithIt() throws IOException {
        for (MapOperation sent : List.of(
                new MapOperation.Put(V, 42, 7),
                new MapOperation.PutIfAbsent(V, 0, 7),
                new MapOperation.Set(V, MapOperation.DEFAULT_TTL, 0),
                new MapOperation.ReplaceIf(V, V, 42, 7),
                new MapOperation.SetTtl(42))) {
            var bytes = new ByteArrayOutputStream();
            sent.writeArguments(new DataOutputStream(bytes));
            var in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
            var read = MapOperation.read(sent.code(), in);
            assertEquals(-1, in.read());
            assertEquals(sent.getClass(), read.getClass());
            var current = sent instanceof MapOperation.PutIfAbsent ? null : new Versioned(V, 1, "a", new Expiry(0, 3));
            assertEquals(
                    sent.apply(current, STAMP).written().expiry(),
                    read.apply(current, STAMP).written().expiry());
        }
    }

    @Test
    void versionsAndOperationsKeepTheirExpiryOnTheWire() throws IOException {
        for (Versioned v : new Versioned[] {
            new Versioned(V, 9, "a"),
            new Versioned(V, 9, "a", new Expiry(123, 0)),
            new Versioned(V, 9, "a", new Expiry(0, 456)),
            new Versioned(null, 9, "a", new Expiry(123, 456))
        }) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            Wire.writeVersioned(new DataOutputStream(bytes), v);
            Versioned read = Wire.readVersioned(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
            assertArrayEquals(v.value(), read.value());
            assertEquals(v.timestamp(), read.timestamp());
            assertEquals(v.writer(), read.writer());
            assertEquals(v.expiry(), read.expiry());
        }
        MapOperation.Put put = new MapOperation.Put(V, 42);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        put.writeArguments(new DataOutputStream(bytes));
        MapOperation read =
                MapOperation.read(put.code(), new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        assertEquals(42, ((MapOperation.Put) read).ttl());
    }

    @Test
    void anEvictionKeepsTheVersionOfTheEntry() {
        Versioned live = new MapOperation.Set(V, 5_000).apply(null, STAMP).written();
        MapOperation.Outcome evicted = new MapOperation.Evict().apply(live, new MapOperation.Stamp(9, "other"));
        assertTrue(evicted.flag());
        assertNull(evicted.value());
        assertTrue(evicted.written().removed());
        assertEquals(live.timestamp(), evicted.written().timestamp());
        assertEquals(live.writer(), evicted.written().writer());
        for (Versioned absent : new Versioned[] {null, live.asRemoved()}) {
            var nothing = new MapOperation.Evict().apply(absent, STAMP);
            assertFalse(nothing.flag());
            assertNull(nothing.written());
        }
    }

    @Test
    void theOperationsOnMemoryLeaveTheStoreOut() throws IOException {
        for (MapOperation sent : List.of(
                new MapOperation.Evict(),
                new MapOperation.Transient(new MapOperation.Set(V, 42, 7)),
                new MapOperation.Transient(new MapOperation.PutIfAbsent(V, 42)),
                new MapOperation.Transient(new MapOperation.ReplaceIf(V, V)),
                new MapOperation.Transient(new MapOperation.ReplaceIf(V, V, 42)),
                new MapOperation.Load(true),
                new MapOperation.Load(false))) {
            assertFalse(sent.reachesStore(), sent.toString());
            assertEquals(sent instanceof MapOperation.Load, sent.readsStore(), sent.toString());
            var bytes = new ByteArrayOutputStream();
            sent.writeArguments(new DataOutputStream(bytes));
            var in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
            var read = MapOperation.read(sent.code(), in);
            assertEquals(-1, in.read());
            assertEquals(sent.getClass(), read.getClass());
            var again = new ByteArrayOutputStream();
            read.writeArguments(new DataOutputStream(again));
            assertArrayEquals(bytes.toByteArray(), again.toByteArray());
        }
        assertTrue(new MapOperation.Set(V, 0).reachesStore());
        assertTrue(new MapOperation.Remove().reachesStore());
        assertFalse(new MapOperation.SetTtl(1).reachesStore());
        assertThrows(IllegalArgumentException.class, () -> new MapOperation.Transient(new MapOperation.Remove()));
        var remove = new DataInputStream(new ByteArrayInputStream(new byte[] {new MapOperation.Remove().code()}));
        byte code = new MapOperation.Transient(new MapOperation.Set(V, 0)).code();
        assertThrows(IOException.class, () -> MapOperation.read(code, remove));
    }

    @Test
    void aVersionSaysWhatItOwesTheStore() {
        MapOperation set = new MapOperation.Set(V, 0);
        MapOperation inMemory = new MapOperation.Transient(set);
        Versioned stored = mark(set, null);
        assertEquals("w", stored.writer());
        assertFalse(StoreMarks.isTransient(stored));
        Versioned kept = mark(inMemory, stored);
        assertTrue(StoreMarks.isTransient(kept));
        assertEquals("w", StoreMarks.unmarked(kept).writer());
        assertSame(kept.value(), StoreMarks.unmarked(kept).value());
        assertSame(stored, StoreMarks.unmarked(stored));
        assertTrue(StoreMarks.isTransient(mark(new MapOperation.SetTtl(5), kept)), "still out of the store");
        assertFalse(StoreMarks.isTransient(mark(new MapOperation.SetTtl(5), stored)));
        assertFalse(StoreMarks.isTransient(mark(set, kept)), "an ordinary write is stored");
        Versioned removed = mark(new MapOperation.Remove(), kept);
        assertTrue(StoreMarks.isDeletion(removed));
        assertEquals("w", StoreMarks.unmarked(removed).writer());
        for (Versioned live : List.of(stored, kept)) {
            assertFalse(StoreMarks.isDeletion(mark(new MapOperation.Evict(), live)), "the store keeps its row");
            assertFalse(StoreMarks.isDeletion(live.asRemoved()), "expired");
        }
    }

    private static Versioned mark(MapOperation operation, Versioned current) {
        return StoreMarks.mark(
                operation, current, operation.apply(current, STAMP).written());
    }
}
