package io.fginc.legio.internal.partition;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.Versioned;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/** What a copy keeps and refuses once it knows of a destruction. */
class FloorsTest {
    private static final String MAP = "orders";
    /** Holds one object per first byte of the key. */
    private static final String SHARED = "__legio.shared";

    private static final long TTL = 1_000;

    private long now;
    private final InMemoryPartitionStore store = new InMemoryPartitionStore(2);
    private final Floors floors = declared(store);

    private Floors declared(InMemoryPartitionStore store) {
        Floors floors = new Floors(store, () -> now, TTL);
        floors.declare(SHARED, key -> Arrays.copyOf(key, 1));
        return floors;
    }

    private static byte[] b(String text) {
        return text.getBytes(UTF_8);
    }

    private static Versioned value(long date, String writer) {
        return new Versioned(b("v"), date, writer);
    }

    private static Versioned removal(long date) {
        return new Versioned(null, date, "destroyer");
    }

    private boolean raise(String map, String object, long date) {
        return floors.raise(0, Floors.key(map, b(object)), removal(date));
    }

    @Test
    void aMapLosesWhatPrecedesItsDestructionInThatPartitionOnly() {
        store.put(0, MAP, b("old"), value(10, "a"));
        store.put(0, MAP, b("removed"), removal(10));
        store.put(0, MAP, b("later"), value(30, "a"));
        store.put(0, "orders2", b("old"), value(10, "a"));
        store.put(1, MAP, b("old"), value(10, "a"));
        assertTrue(raise(MAP, "", 20));
        assertNull(store.get(0, MAP, b("old")));
        assertNull(store.get(0, MAP, b("removed")), "nor a marker of its own for each key");
        assertNotNull(store.get(0, MAP, b("later")), "the latest write wins, as for a removal");
        assertNotNull(store.get(0, "orders2", b("old")));
        assertNotNull(store.get(1, MAP, b("old")), "the other partition has its own floor");

        assertTrue(floors.cover(0, MAP, b("old"), value(20, "a")));
        assertFalse(floors.cover(0, MAP, b("old"), value(21, "a")));
        assertFalse(raise(MAP, "", 15), "an older destruction changes nothing");
        assertEquals(20, floors.of(0, MAP, b("any")));
    }

    @Test
    void aLateFloorRemovesSeveralPagesButKeepsTheNewerKeys() {
        for (int i = 0; i < 5_000; i++) store.put(0, MAP, b("k" + i), value(i % 3 == 0 ? 30 : 10, "a"));
        assertTrue(raise(MAP, "", 20));
        for (int i = 0; i < 5_000; i++) {
            assertEquals(i % 3 == 0, store.get(0, MAP, b("k" + i)) != null, "k" + i);
        }
    }

    @Test
    void aDestroyedMapWithNothingLaterLeavesTheStore() {
        store.put(0, MAP, b("old"), value(10, "a"));
        raise(MAP, "", 20);
        assertFalse(store.maps(0).contains(MAP));
    }

    @Test
    void theEntryOfADestroyedObjectIsRefusedWhateverItsLastWrite() {
        store.put(0, SHARED, b("a1"), value(10, "m"));
        store.put(0, SHARED, b("a2"), value(10, "m"));
        store.put(0, SHARED, b("b1"), value(10, "m"));
        raise(SHARED, "a", 20);
        assertNull(store.get(0, SHARED, b("a1")));
        assertNull(store.get(0, SHARED, b("a2")));
        assertNotNull(store.get(0, SHARED, b("b1")), "another object of the same map");

        assertTrue(floors.cover(0, SHARED, b("a1"), value(50, "m")), "written far from the destruction, after it");
        String since = Floors.writer("m", floors.of(0, SHARED, b("a1")));
        assertFalse(floors.cover(0, SHARED, b("a1"), value(50, since)), "created after it");
        raise(SHARED, "a", 60);
        assertTrue(floors.cover(0, SHARED, b("a1"), value(70, since)), "then destroyed again");
        assertFalse(floors.cover(0, SHARED, b("a1"), removal(70)), "a later removal is kept: it only removes");
    }

    @Test
    void anOldFloorOfASharedMapOnlyDatesThenGoes() {
        long date = 50_000L << 16;
        byte[] key = Floors.key(SHARED, b("a"));
        store.put(0, SHARED, b("a1"), value(date + 1, "m"));
        now = 50_000 + TTL + 1;
        assertTrue(raise(SHARED, "a", date));
        assertNotNull(store.get(0, SHARED, b("a1")), "may belong to an object created once the floor was forgotten");
        assertFalse(floors.cover(0, SHARED, b("a1"), value(date + 1, "m")));
        assertEquals(date, floors.of(0, SHARED, b("a1")), "a new entry still follows it");
        assertFalse(floors.forgotten(key, date));

        now = 50_000 + TTL + TTL / 10 + 1;
        assertTrue(floors.forgotten(key, date));
        store.remove(0, Floors.MAP, key);
        assertFalse(raise(SHARED, "a", date), "no copy takes it back");
        assertEquals(0, floors.of(0, SHARED, b("a1")));
        assertFalse(floors.forgotten(Floors.key(MAP, b("")), date), "goes as any removal marker");
    }

    @Test
    void aWriterCarriesTheDestructionItFollows() {
        assertEquals(0, Floors.incarnation("member-1"));
        assertEquals("member-1", Floors.writer("member-1", 0));
        long date = 1_798_000_000_000L << 16;
        assertEquals(date, Floors.incarnation(Floors.writer("member-1", date)));
    }

    @Test
    void aRestartAppliesTheFloorsFoundInTheStore() {
        raise(MAP, "", 20);
        // A disk where the entry was written again after the floor, by an earlier version of the copy.
        store.put(0, MAP, b("old"), value(10, "a"));
        Floors restarted = declared(store);
        assertEquals(0, restarted.of(0, MAP, b("old")));
        restarted.recover(0);
        restarted.recover(1);
        assertNull(store.get(0, MAP, b("old")));
        assertTrue(restarted.cover(0, MAP, b("old"), value(10, "a")));
    }
}
