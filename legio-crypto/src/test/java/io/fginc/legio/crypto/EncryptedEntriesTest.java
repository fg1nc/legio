package io.fginc.legio.crypto;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.api.LegioException;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class EncryptedEntriesTest {
    @Test
    void theKeyInsideAValueSurvivesAnyLength() {
        for (int length : new int[] {0, 1, 127, 128, 300, 20_000}) {
            byte[] key = new byte[length];
            Arrays.fill(key, (byte) 7);
            byte[] plain = EncryptedEntries.withKey(key, new byte[] {42});
            assertArrayEquals(key, EncryptedEntries.keyOf("m", plain));
            assertArrayEquals(new byte[] {42}, EncryptedEntries.valueOf("m", plain));
        }
        assertThrows(LegioException.class, () -> EncryptedEntries.keyOf("m", new byte[] {(byte) 0x85}));
        assertThrows(LegioException.class, () -> EncryptedEntries.keyOf("m", new byte[] {5, 1}));
    }
}
