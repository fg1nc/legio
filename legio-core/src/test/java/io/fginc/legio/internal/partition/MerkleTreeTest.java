package io.fginc.legio.internal.partition;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.util.List;
import org.junit.jupiter.api.Test;

class MerkleTreeTest {
    @Test
    void orderIsIrrelevantAndAllVersionFieldsMatter() {
        var v = new Versioned(new byte[] {1}, 4, "node");
        var a = new StoredEntry("a", new byte[] {0}, v);
        var b = new StoredEntry("a", new byte[] {1}, v);
        var base = new MerkleTree(items(a, b));
        assertArrayEquals(base.root(), new MerkleTree(items(b, a)).root());
        for (var change : List.of(
                v.asRemoved(),
                new Versioned(v.value(), 5, "node"),
                new Versioned(v.value(), 4, "peer"),
                new Versioned(v.value(), 4, "node", new Expiry(123, 456)))) {
            var different = new MerkleTree(items(b, new StoredEntry(a.map(), a.key(), change)));
            assertEquals(List.of(MerkleTree.range(a)), base.differences(different.leaves()));
            assertFalse(java.util.Arrays.equals(base.root(), different.root()));
        }
    }

    @Test
    void aKnownDigestStandsForTheValue() {
        var v = new Versioned(new byte[] {1, 2, 3}, 4, "node");
        var e = new StoredEntry("m", new byte[] {7}, v);
        var withValue = new MerkleTree(items(e));
        var digest = new EntryVersion("m", e.key(), 4, "node", Expiry.NONE, false, 3, sha256(v.value()));
        var withDigest = new MerkleTree(List.of(new MerkleTree.Item(digest, null)));
        assertArrayEquals(withValue.root(), withDigest.root());
    }

    private static List<MerkleTree.Item> items(StoredEntry... entries) {
        return java.util.Arrays.stream(entries).map(MerkleTree.Item::of).toList();
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return java.security.MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
