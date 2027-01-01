package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.engine.EngineHost.KeyValue;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class KeyOrderedTest {

    private static final Comparator<KeyValue> ORDER = (a, b) -> Arrays.compareUnsigned(a.key(), b.key());

    @Test
    void theOrderIsThatOfTheKeysWhateverTheSize() {
        Random random = new Random(3);
        int block = KeyOrdered.BLOCK;
        for (int size : new int[] {0, 1, 2, block - 1, block, block + 1, 2 * block + 1, 5000, 40_000}) {
            List<KeyValue> entries = new ArrayList<>(IntStream.range(0, size)
                    .mapToObj(i -> new KeyValue(key(i * 7919), new byte[] {(byte) i}))
                    .toList());
            check(entries);
            check(entries.stream().sorted(ORDER).toList());
            check(entries.stream().sorted(ORDER.reversed()).toList());
            Collections.shuffle(entries, random);
            check(entries);
        }
    }

    /** Of several lengths, some starting with others, with bytes that are negative. */
    private static byte[] key(int i) {
        byte[] whole = ByteBuffer.allocate(4).putInt(i).array();
        return i % 3 == 0 ? ByteBuffer.allocate(5).put(whole).array() : whole;
    }

    private static void check(List<KeyValue> entries) {
        KeyOrdered read = new KeyOrdered(entries);
        for (KeyValue expected : entries.stream().sorted(ORDER).toList()) {
            var record = read.next();
            assertSame(expected.key(), record.key());
            assertArrayEquals(expected.value(), record.value());
        }
        assertFalse(read.hasNext());
        assertThrows(NoSuchElementException.class, read::next);
    }
}
