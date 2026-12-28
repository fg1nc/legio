package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.files.InMemoryMaps;
import io.fginc.legio.internal.nearcache.NearCachedMaps;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.spi.Serializer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class CheckedMapMutationTest {
    @Test
    void retriesCheckTheNewTypeAfterAConcurrentWrite() {
        var store = new InMemoryMaps();
        var codec = DefaultSerializer.withDefaults();
        var other = new LegioMap<String, Object>("mixed", store, codec);
        var interfere = new AtomicBoolean();
        // Install an integer precisely between reading the old bytes and submitting the mutation.
        var racing = new Serializer() {
            @Override
            public byte[] toBytes(Object value) {
                return codec.toBytes(value);
            }

            @Override
            public Object fromBytes(byte[] bytes) {
                if (interfere.getAndSet(false)) other.put("key", 42);
                return codec.fromBytes(bytes);
            }
        };
        var map = new LegioMap<String, String>("mixed", store, racing);

        other.put("key", "initial");
        interfere.set(true);
        assertThrows(ClassCastException.class, () -> map.putChecked("key", "new", String.class, Duration.ZERO));
        assertEquals(42, other.get("key"));

        other.put("key", "initial");
        interfere.set(true);
        assertThrows(ClassCastException.class, () -> map.removeChecked("key", String.class));
        assertEquals(42, other.get("key"));
    }

    /** A miss remembered by this JVM's near cache must not decide a checked removal. */
    @Test
    void checkedOperationsReadThePrimaryNotTheNearCache() {
        var store = new InMemoryMaps();
        var codec = DefaultSerializer.withDefaults();
        // No invalidation stream: the cached miss stays until its time to live, like an invalidation still in flight.
        var settings = MapConfig.builder()
                .nearCache(NearCacheConfig.builder()
                        .cacheMisses(true)
                        .invalidateOnChange(false)
                        .build())
                .build();
        var cached = new NearCachedMaps(store, name -> settings, SystemClock.INSTANCE);
        var map = new LegioMap<String, String>("m", cached, codec);
        var elsewhere = new LegioMap<String, String>("m", store, codec);

        assertNull(map.get("key"));
        elsewhere.put("key", "written elsewhere");
        assertNull(map.get("key"), "the near cache still remembers the miss");

        assertEquals("written elsewhere", map.removeChecked("key", String.class));
        assertNull(elsewhere.get("key"));

        assertNull(map.get("key"));
        elsewhere.put("key", "again");
        assertEquals("again", map.replaceChecked("key", "replaced", String.class));
        assertEquals("replaced", elsewhere.get("key"));
    }

    @Test
    void replaceCheckedLeavesAnotherTypeAndAnAbsentKeyAlone() {
        var store = new InMemoryMaps();
        var codec = DefaultSerializer.withDefaults();
        var mixed = new LegioMap<String, Object>("mixed", store, codec);
        var text = new LegioMap<String, String>("mixed", store, codec);
        mixed.put("number", 42);
        assertThrows(ClassCastException.class, () -> text.replaceChecked("number", "changed", String.class));
        assertEquals(42, mixed.get("number"));
        assertNull(text.replaceChecked("absent", "changed", String.class));
        assertNull(mixed.get("absent"));
        text.put("word", "before");
        assertEquals("before", text.replaceChecked("word", "after", String.class));
        assertEquals("after", text.get("word"));
    }

    @Test
    void aValueThatCannotBeReadHereIsRefusedAsAnotherType() {
        var store = new InMemoryMaps();
        var codec = DefaultSerializer.withDefaults();
        var writer = new LegioMap<String, String>("m", store, codec);
        var unreadable = new Serializer() {
            @Override
            public byte[] toBytes(Object value) {
                return codec.toBytes(value);
            }

            @Override
            public Object fromBytes(byte[] bytes) {
                throw new LegioException("class Foreign is not found");
            }
        };
        var map = new LegioMap<String, String>("m", store, unreadable);
        writer.put("key", "stored");
        var refused = assertThrows(ClassCastException.class, () -> map.putChecked("key", "x", String.class));
        assertInstanceOf(LegioException.class, refused.getCause());
        assertThrows(ClassCastException.class, () -> map.replaceChecked("key", "x", String.class));
        assertThrows(ClassCastException.class, () -> map.removeChecked("key", String.class));
        assertEquals("stored", writer.get("key"));
    }

    /** A key rewritten by others between every read and swap is refused, not retried forever. */
    @Test
    void aKeyThatKeepsChangingIsRefusedAfterABoundedNumberOfTries() {
        var store = new InMemoryMaps();
        var codec = DefaultSerializer.withDefaults();
        var other = new LegioMap<String, String>("busy", store, codec);
        var writes = new AtomicInteger();
        var racing = new Serializer() {
            @Override
            public byte[] toBytes(Object value) {
                return codec.toBytes(value);
            }

            @Override
            public Object fromBytes(byte[] bytes) {
                other.put("key", "other " + writes.incrementAndGet());
                return codec.fromBytes(bytes);
            }
        };
        var map = new LegioMap<String, String>("busy", store, racing);
        other.put("key", "initial");
        for (Runnable operation : List.<Runnable>of(
                () -> map.putChecked("key", "mine", String.class),
                () -> map.replaceChecked("key", "mine", String.class),
                () -> map.removeChecked("key", String.class))) {
            assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
                var refused = assertThrows(LegioException.class, operation::run);
                assertTrue(refused.getMessage().contains("changed 100 times"), refused.getMessage());
            });
            assertTrue(other.get("key").startsWith("other "), "nothing written");
        }
    }

    @Test
    void anExplicitTimeToLiveMustBeGiven() {
        var map = new LegioMap<String, String>("m", new InMemoryMaps(), DefaultSerializer.withDefaults());
        assertThrows(NullPointerException.class, () -> map.putChecked("key", "value", String.class, null));
        assertNull(map.get("key"));
    }
}
