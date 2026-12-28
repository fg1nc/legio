package io.fginc.legio.internal.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class InMemoryPartitionStoreTest {

    private final InMemoryPartitionStore store = new InMemoryPartitionStore(2);

    private static byte[] key(int i) {
        return new byte[] {(byte) i};
    }

    private static Versioned value(int size) {
        return new Versioned(new byte[size], 1, "w");
    }

    @Test
    void keysChosenToShareAHashCostNoMoreThanOrdinaryKeys() {
        CollidingKeys.assertCollisionsCostNoMore(store);
    }

    @Test
    void countsLiveEntriesAndEstimatesTheirBytes() {
        store.put(0, "m", key(1), value(10));
        store.put(0, "m", key(2), value(20));
        store.put(0, "m", key(3), new Versioned(null, 2, "w"));
        store.put(0, "other", key(1), value(5));
        assertEquals(2, store.liveCount(0, "m"));
        assertEquals(3 * (InMemoryPartitionStore.ENTRY_OVERHEAD + 1) + 30, store.estimatedBytes(0, "m"));

        store.put(0, "m", key(1), new Versioned(null, 3, "w"));
        assertEquals(1, store.liveCount(0, "m"));
        assertEquals(3 * (InMemoryPartitionStore.ENTRY_OVERHEAD + 1) + 20, store.estimatedBytes(0, "m"));
        store.remove(0, "m", key(2));
        assertNull(store.get(0, "m", key(2)));
        assertEquals(0, store.liveCount(0, "m"));
        assertEquals(1, store.liveCount(0, "other"));
        assertEquals(0, store.liveCount(1, "m"));
    }

    @Test
    void removeIfKeepsTheIndexAndTheSampleListInStep() {
        for (int i = 0; i < 100; i++) {
            store.put(1, "m", key(i), value(1));
        }
        store.removeIf(1, e -> e.key()[0] % 3 == 0);
        assertEquals(66, store.liveCount(1, "m"));
        for (int i = 0; i < 100; i++) {
            assertEquals(i % 3 != 0, store.get(1, "m", key(i)) != null, "key " + i);
        }
        Set<Integer> sampled = new HashSet<>();
        SplittableRandom random = new SplittableRandom(7);
        for (int round = 0; round < 200; round++) {
            List<StoredEntry> sample = store.sample(1, "m", 15, random);
            assertEquals(15, sample.size());
            assertEquals(
                    15,
                    sample.stream()
                            .map(e -> e.key()[0])
                            .collect(Collectors.toSet())
                            .size(),
                    "distinct");
            sample.forEach(e -> sampled.add((int) e.key()[0]));
        }
        assertEquals(66, sampled.size(), "every live entry gets sampled");
        assertTrue(sampled.stream().allMatch(i -> i % 3 != 0));
    }

    @Test
    void sampleSkipsRemovalMarkersAndReturnsFewerWhenTheMapIsSmall() {
        store.put(0, "m", key(1), value(1));
        store.put(0, "m", key(2), new Versioned(null, 1, "w"));
        List<StoredEntry> sample = store.sample(0, "m", 15, new SplittableRandom(1));
        assertEquals(1, sample.size());
        assertArrayEquals(key(1), sample.get(0).key());
        assertEquals(List.of(), store.sample(0, "none", 15, new SplittableRandom(1)));
    }

    @Test
    void touchRecordsReadsAndSurvivesARewrite() {
        store.touch(0, "m", key(1), 50);
        assertEquals(EntryAccess.NONE, store.access(0, "m", key(1)));
        store.put(0, "m", key(1), value(1));
        assertEquals(EntryAccess.NONE, store.access(0, "m", key(1)));
        store.touch(0, "m", key(1), 100);
        store.touch(0, "m", key(1), 90);
        store.put(0, "m", key(1), value(2));
        assertEquals(new EntryAccess(100, 2), store.access(0, "m", key(1)));
    }
}
