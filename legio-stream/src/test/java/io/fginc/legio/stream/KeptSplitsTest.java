package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.stream.api.StreamRuntime;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import org.junit.jupiter.api.Test;

class KeptSplitsTest {

    private static StreamRuntime.Split split(String id, int bytes) {
        return new StreamRuntime.Split(id, List.of("m" + bytes), new byte[] {(byte) bytes});
    }

    @Test
    void aSplitListedAgainKeepsTheBytesOfItsFirstListing() {
        KeptSplits.Merged first = KeptSplits.none().merge(List.of(split("a", 1), split("b", 2)));
        assertTrue(first.added());
        KeptSplits.Merged again = first.kept().merge(List.of(split("a", 9), split("b", 2)));
        assertFalse(again.added(), "nothing new to keep");
        assertArrayEquals(new byte[] {1}, again.splits().getFirst().bytes());
        assertEquals(List.of("m9"), again.splits().getFirst().preferred(), "where it prefers to run is listed anew");
    }

    @Test
    void aSplitListedForTheFirstTimeIsKeptToo() {
        KeptSplits kept = KeptSplits.none().merge(List.of(split("a", 1))).kept();
        KeptSplits.Merged merged = kept.merge(List.of(split("a", 7), split("c", 3)));
        assertTrue(merged.added());
        assertEquals(List.of("a", "c"), List.copyOf(merged.kept().bytes().keySet()));
        assertArrayEquals(new byte[] {3}, merged.splits().get(1).bytes());
        assertEquals(
                List.of("a"),
                kept.merge(List.of(split("a", 1))).splits().stream()
                        .map(StreamRuntime.Split::id)
                        .toList());
    }

    @Test
    void keptSplitsReadBackAsWritten() {
        KeptSplits kept =
                KeptSplits.none().merge(List.of(split("a", 1), split("b", 2))).kept();
        KeptSplits read = KeptSplits.decode(kept.encode());
        assertEquals(List.of("a", "b"), List.copyOf(read.bytes().keySet()));
        assertArrayEquals(new byte[] {2}, read.bytes().get("b"));
    }

    @Test
    void aCountBeyondTheBytesIsRefused() {
        byte[] lying =
                ByteBuffer.allocate(5).put((byte) 1).putInt(Integer.MAX_VALUE).array();
        assertThrows(UncheckedIOException.class, () -> KeptSplits.decode(lying));
    }
}
