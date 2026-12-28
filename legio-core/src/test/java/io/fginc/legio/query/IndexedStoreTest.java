package io.fginc.legio.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MapConfig.IndexType;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.Versioned;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/** Indexes kept by the store decorator: built from the entries, then following every change. */
class IndexedStoreTest {

    private abstract static class TestReader implements IndexedStore.Reader {
        @Override
        public io.fginc.legio.spi.QueryStore.Plan plan(IndexedStore indexes, String map, Object request) {
            throw new AssertionError("This test supplies lookups directly");
        }
    }

    /** Values are "city|age" in UTF-8; "?" cannot be read. */
    private static final IndexedStore.Reader RUNTIME = new TestReader() {

        @Override
        public Object[] attributes(List<String> paths, byte[] key, byte[] value) {
            String text = new String(value, StandardCharsets.UTF_8);
            if (text.equals("?")) {
                throw new IllegalStateException("unreadable");
            }
            String[] parts = text.split("\\|");
            Object[] attributes = new Object[paths.size()];
            for (int i = 0; i < attributes.length; i++) {
                attributes[i] = switch (paths.get(i)) {
                    case "city" -> parts[0];
                    case "age" -> parts.length > 1 ? Long.parseLong(parts[1]) : null;
                    default -> throw new IllegalArgumentException(paths.get(i));
                };
            }
            return attributes;
        }

        @Override
        public Comparator<Object> order() {
            return Comparator.comparing(Object::toString, Comparator.comparingLong(Long::parseLong));
        }
    };

    private static final IndexLookup PARIS = new IndexLookup.Equal("city", List.of("Paris"));
    private static final IndexLookup THIRTIES = new IndexLookup.Range("age", 30L, true, 40L, false);

    private final IndexedStore store = new IndexedStore(
            new InMemoryPartitionStore(4),
            4,
            map -> map.equals("people") ? Map.of("city", IndexType.HASH, "age", IndexType.SORTED) : Map.of());

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private void put(String key, String value) {
        store.put(1, "people", bytes(key), new Versioned(value == null ? null : bytes(value), 1, "w"));
    }

    private Set<String> find(IndexLookup lookup) {
        Collection<byte[]> keys = store.candidates(1, "people", lookup);
        if (keys == null) {
            return null;
        }
        Set<String> found = new TreeSet<>();
        keys.forEach(k -> found.add(new String(k, StandardCharsets.UTF_8)));
        return found;
    }

    @Test
    void noRuntimeOrNoIndexMeansAScan() {
        put("a", "Paris|30");
        assertNull(find(PARIS), "no runtime yet");
        store.readAttributesWith(RUNTIME);
        assertNull(store.candidates(1, "other", PARIS), "a map without index");
        assertEquals(Set.of("a"), find(PARIS));
        assertNull(find(new IndexLookup.Range("city", "A", true, null, false)), "a range on a hash index");
        assertNull(find(new IndexLookup.Equal("name", List.of("x"))), "an attribute without index");
    }

    @Test
    void anIndexIsBuiltFromTheEntriesThenFollowsEveryChange() {
        store.readAttributesWith(RUNTIME);
        put("a", "Paris|30");
        put("b", "Lyon|35");
        put("c", "Paris|52");
        put("gone", null);
        assertTrue(store.indexedMaps().contains("people"));
        assertFalse(store.isBuilt(1, "people"));
        assertEquals(3, store.build(1, "people"), "removal markers are not indexed");
        assertEquals(Set.of("a", "c"), find(PARIS));
        assertEquals(Set.of("a", "b"), find(THIRTIES));
        assertEquals(Set.of("a"), find(new IndexLookup.All(List.of(PARIS, THIRTIES))));
        assertEquals(Set.of("a", "b", "c"), find(new IndexLookup.Any(List.of(PARIS, THIRTIES))));
        assertEquals(Set.of("c"), find(new IndexLookup.Range("age", 40L, true, null, false)));
        assertEquals(Set.of(), find(new IndexLookup.Range("age", 40L, true, 30L, true)));

        put("a", "Lyon|31");
        put("d", "Paris");
        assertEquals(Set.of("c", "d"), find(PARIS));
        assertEquals(Set.of("a", "b"), find(THIRTIES));
        put("c", null);
        assertEquals(Set.of("d"), find(PARIS), "a removal marker leaves the index");
        store.remove(1, "people", bytes("d"));
        assertEquals(Set.of(), find(PARIS));
        store.removeIf(1, e -> new String(e.key(), StandardCharsets.UTF_8).equals("b"));
        assertEquals(Set.of("a"), find(THIRTIES));

        put("x", "?");
        assertEquals(Set.of("x"), find(PARIS), "an unreadable entry is a candidate of every lookup");
        assertEquals(Set.of("a", "x"), find(THIRTIES));
        put("x", "Paris|1");
        assertEquals(Set.of("x"), find(PARIS));
        assertEquals(Set.of("a"), find(THIRTIES));

        store.removeMap(1, "people");
        assertFalse(store.isBuilt(1, "people"));
        assertEquals(Set.of(), find(PARIS), "rebuilt from an empty partition");
        put("y", "Paris|33");
        assertEquals(Set.of("y"), find(PARIS));
        store.clear(1);
        assertFalse(store.hasIndexes(1));
        put("z", "Paris|33");
        store.build(1, "people");
        store.drop(1);
        assertFalse(store.isBuilt(1, "people"));
        assertEquals(Set.of("z"), find(PARIS), "built again on demand");
    }

    @Test
    void attributesReadBeforeTheLockAreFiledWithoutReadingTheValueAgain() {
        int[] reads = {0};
        store.readAttributesWith(new TestReader() {

            @Override
            public Object[] attributes(List<String> paths, byte[] key, byte[] value) throws Exception {
                reads[0]++;
                return RUNTIME.attributes(paths, key, value);
            }

            @Override
            public Comparator<Object> order() {
                return RUNTIME.order();
            }
        });
        put("a", "Lyon|30");
        store.build(1, "people");
        assertEquals(1, reads[0]);

        byte[] paris = bytes("Paris|31");
        Runnable prepared = store.prepareWrite(1, "people", bytes("a"), paris);
        assertEquals(2, reads[0], "read before the lock");
        store.put(1, "people", bytes("a"), new Versioned(paris, 2, "w"));
        assertEquals(2, reads[0], "the write under the lock files what was read");
        assertEquals(Set.of("a"), find(PARIS));
        assertEquals(Set.of("a"), find(THIRTIES));

        store.put(1, "people", bytes("b"), new Versioned(paris, 2, "w"));
        assertEquals(3, reads[0], "the same bytes under another key are read again");
        prepared.run();
        store.put(1, "people", bytes("a"), new Versioned(paris, 3, "w"));
        assertEquals(4, reads[0], "forgotten: read again");
        assertEquals(Set.of("a", "b"), find(PARIS));

        byte[] unreadable = bytes("?");
        Runnable failed = store.prepareWrite(1, "people", bytes("c"), unreadable);
        store.put(1, "people", bytes("c"), new Versioned(unreadable, 4, "w"));
        failed.run();
        assertEquals(5, reads[0]);
        assertEquals(Set.of("a", "b", "c"), find(PARIS), "a failure read before the lock still makes a candidate");

        assertEquals(IndexedStore.NONE, store.prepareWrite(1, "other", bytes("a"), paris), "no index: nothing read");
        assertEquals(IndexedStore.NONE, store.prepareWrite(2, "people", bytes("a"), paris), "not built here");
        assertEquals(5, reads[0]);
    }
}
