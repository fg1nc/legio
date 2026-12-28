package io.fginc.legio.files;

import io.fginc.legio.internal.crypto.EncryptedMaps;
import io.fginc.legio.internal.crypto.MapCipher;
import io.fginc.legio.internal.crypto.Protection;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.files.InMemoryMaps;
import io.fginc.legio.spi.KeyProvider;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * Every test of {@link FileTreeTest} again, on an encrypted tree: blocks, metadata and paths are
 * sealed, paths stored as their HMAC, and the tree behaves the same.
 */
class EncryptedFileTreeTest extends FileTreeTest {

    @Override
    Maps maps(InMemoryMaps stored) {
        Random random = new Random(46);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        random.nextBytes(hmac);
        KeyProvider keys =
                KeyProvider.builder().key("k1", key).current("k1").hmacKey(hmac).build();
        return new EncryptedMaps(
                stored,
                map -> map.startsWith(FileTrees.MAP_PREFIX) ? Protection.KEYS_AND_VALUES : Protection.NONE,
                MapCipher.create(keys, random::nextBytes));
    }

    /**
     * Directory records, move records and marks hold names: stored, they are sealed values under
     * HMAC keys, at every step of a move between two directories.
     */
    @Test
    void namesAreSealedInEveryMapAtEveryStepOfAMove() throws IOException {
        tree.createDirectories("confidential-plans/merger");
        tree.createDirectory("vault-room");
        write("confidential-plans/merger/terms.txt", "x".getBytes(StandardCharsets.UTF_8));
        for (int crashAt = 0; crashAt < 40; crashAt++) {
            stored.failAfter(crashAt);
            try {
                tree.move("confidential-plans", "vault-room/confidential-plans", false);
                tree.move("vault-room/confidential-plans", "confidential-plans", false);
            } catch (IOException cut) {
                // leaves marks and move records in place: checked below
            }
            stored.failAfter(Long.MAX_VALUE);
            clock.advance(MoveLock.LEASE.plusSeconds(1)); // a cut move frees the move lock
            for (String map : stored.mapNames()) {
                for (Maps.KeyValue kv : stored.entries(map)) {
                    for (String secret : List.of("confidential", "merger", "terms", "vault")) {
                        byte[] s = secret.getBytes(StandardCharsets.UTF_8);
                        org.junit.jupiter.api.Assertions.assertFalse(
                                contains(kv.key(), s) || contains(kv.value(), s),
                                secret + " in clear in " + map + " after " + crashAt + " operations");
                    }
                }
            }
        }
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= haystack.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }
}
