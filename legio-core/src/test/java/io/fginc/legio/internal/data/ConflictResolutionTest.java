package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.MapConfig;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ConflictResolver;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.Versioned;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/** The rule that settles two copies of an entry for a map with a resolver, without a cluster. */
class ConflictResolutionTest {

    private static final byte[] KEY = {1};

    private static final Clock CLOCK = new Clock() {
        @Override
        public long millis() {
            return 0;
        }

        @Override
        public long nanos() {
            return 0;
        }
    };

    /** Values are comma-separated letters; the resolver keeps their sorted union. */
    private static byte[] set(String letters) {
        return letters.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(Versioned v) {
        return new String(v.value(), StandardCharsets.UTF_8);
    }

    private static String union(String a, String b) {
        TreeSet<String> all = new TreeSet<>();
        for (String s : (a + "," + b).split(",")) if (!s.isEmpty()) all.add(s);
        return String.join(",", all);
    }

    /** What the resolver was given, older first. */
    private final List<String> calls = new ArrayList<>();

    private final io.fginc.legio.internal.partition.Floors floors = new io.fginc.legio.internal.partition.Floors(
            new io.fginc.legio.internal.store.InMemoryPartitionStore(1), () -> 0, 1_000);

    private ConflictResolution resolution(boolean resolver) {
        MapConfig settings = resolver
                ? MapConfig.builder()
                        .conflictResolver(ConflictResolver.<Object, Object>merging((a, b) -> a))
                        .build()
                : MapConfig.DEFAULT;
        LegioConfig config = LegioConfig.builder().map("m", settings).build();
        ConflictResolution r =
                new ConflictResolution(config, config::mapConfig, null, CLOCK, null, () -> "self", floors);
        r.runWith((map, key, older, newer) -> {
            calls.add(text(older) + "<" + text(newer));
            String merged = union(text(older), text(newer));
            if (merged.equals(text(newer))) return newer.value();
            if (merged.equals(text(older))) return older.value();
            if (merged.contains("boom")) throw new IllegalStateException("boom");
            return set(merged);
        });
        return r;
    }

    @Test
    void onlyMapsWithAResolverAreSettledByIt() {
        assertFalse(resolution(false).resolves("m"));
        ConflictResolution r = resolution(true);
        assertTrue(r.resolves("m"));
        assertFalse(r.resolves("other"));
        LegioConfig explicit = LegioConfig.builder()
                .map(
                        "m",
                        MapConfig.builder()
                                .conflictResolver(ConflictResolver.latestWins())
                                .build())
                .build();
        assertFalse(new ConflictResolution(explicit, explicit::mapConfig, null, CLOCK, null, () -> "self", floors)
                .resolves("m"));
    }

    @Test
    void theOlderVersionComesFirstWhicheverCopyHoldsIt() {
        ConflictResolution r = resolution(true);
        Versioned older = new Versioned(set("a"), 10, "w1");
        Versioned newer = new Versioned(set("b"), 20, "w1", new Expiry(5_000, 0));
        Versioned one = r.resolve(0, "m", KEY, older, newer);
        Versioned other = r.resolve(0, "m", KEY, newer, older);
        assertEquals(List.of("a<b", "a<b"), calls);
        assertEquals("a,b", text(one));
        assertArrayEquals(one.value(), other.value());
        assertEquals(20, one.timestamp(), "a merged value is dated like its newest write");
        assertEquals("w1", one.writer());
        assertEquals(newer.expiry(), one.expiry());
    }

    @Test
    void aResultEqualToOneVersionKeepsThatVersion() {
        ConflictResolution r = resolution(true);
        Versioned small = new Versioned(set("a"), 30, "w2");
        Versioned large = new Versioned(set("a,b"), 10, "w1");
        assertSame(large, r.resolve(0, "m", KEY, small, large));
        assertSame(large, r.resolve(0, "m", KEY, large, small));
    }

    @Test
    void removalsAndIdenticalCopies() {
        ConflictResolution r = resolution(true);
        Versioned live = new Versioned(set("a"), 10, "w1");
        Versioned laterRemoval = new Versioned(null, 50, "w2");
        assertSame(live, r.resolve(0, "m", KEY, live, laterRemoval), "a live value wins over a removal");
        assertSame(live, r.resolve(0, "m", KEY, laterRemoval, live));
        Versioned expired = live.asRemoved();
        assertSame(expired, r.resolve(0, "m", KEY, live, expired), "the expiry of the same write wins");
        assertSame(expired, r.resolve(0, "m", KEY, expired, live));
        Versioned earlierRemoval = new Versioned(null, 5, "w9");
        assertSame(laterRemoval, r.resolve(0, "m", KEY, earlierRemoval, laterRemoval));
        assertSame(laterRemoval, r.resolve(0, "m", KEY, laterRemoval, earlierRemoval));
        Versioned same = new Versioned(set("a"), 40, "w3");
        assertSame(same, r.resolve(0, "m", KEY, live, same), "equal values: the latest version");
        assertSame(live, r.resolve(0, "m", KEY, null, live));
        assertTrue(calls.isEmpty(), "the resolver only sees two live, different values");
    }

    @Test
    void aFailingResolverKeepsTheLatestWrite() {
        ConflictResolution r = resolution(true);
        Versioned older = new Versioned(set("a"), 10, "w1");
        Versioned newer = new Versioned(set("boom"), 20, "w1");
        assertSame(newer, r.resolve(0, "m", KEY, older, newer));
        assertSame(newer, r.resolve(0, "m", KEY, newer, older));
    }

    /**
     * Copies merged two by two in random orders, as members meet, all end with the union and the
     * version of the newest write: the result depends on the set of copies only.
     */
    @Test
    void anyOrderOfPairwiseMergesGivesTheSameEntry() {
        ConflictResolution r = resolution(true);
        List<Versioned> writes = List.of(
                new Versioned(set("a"), 10, "w1"),
                new Versioned(set("b"), 12, "w2"),
                new Versioned(set("c"), 12, "w3"),
                new Versioned(null, 15, "w1"),
                new Versioned(set("a,d"), 11, "w4"));
        Random random = new Random(3);
        Versioned first = null;
        for (int round = 0; round < 200; round++) {
            List<Versioned> copies = new ArrayList<>(writes);
            while (copies.size() > 1) {
                int i = random.nextInt(copies.size());
                Versioned a = copies.remove(i);
                int j = random.nextInt(copies.size());
                Versioned b = copies.get(j);
                copies.set(j, random.nextBoolean() ? r.resolve(0, "m", KEY, a, b) : r.resolve(0, "m", KEY, b, a));
            }
            Versioned result = copies.getFirst();
            if (first == null) first = result;
            assertEquals("a,b,c,d", text(result));
            assertEquals(first.timestamp(), result.timestamp());
            assertEquals(first.writer(), result.writer());
        }
        assertEquals(12, first.timestamp());
        assertEquals("w3", first.writer());
    }
}
