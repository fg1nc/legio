package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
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
                new MapOperation.Delete());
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
}
