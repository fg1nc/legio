package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Which maps are kept off-heap, their limit, and a node asked for them without the module. */
class OffHeapConfigTest {

    @Test
    void mapsStayOnTheHeapUnlessAsked() {
        assertSame(MapConfig.Storage.HEAP, MapConfig.DEFAULT.storage());
        LegioConfig config = LegioConfig.builder().build();
        assertFalse(config.offHeap());
        assertFalse(config.offHeap("orders"));
        assertEquals(Long.MAX_VALUE, config.offHeapMaxBytes(), "no limit by default");
    }

    @Test
    void aMapSettingOrANamePutsAMapOffHeap() {
        MapConfig offHeap = MapConfig.builder()
                .storage(MapConfig.Storage.OFF_HEAP)
                .maxSize(10)
                .build();
        assertSame(MapConfig.Storage.OFF_HEAP, offHeap.toBuilder().build().storage(), "kept by a variant");
        assertTrue(offHeap.toString().contains("OFF_HEAP"), offHeap.toString());

        LegioConfig config = LegioConfig.builder()
                .map("sessions", offHeap)
                .offHeapMaps("cache-*", "prices")
                .build();
        assertTrue(config.offHeap());
        assertTrue(config.offHeap("sessions"));
        assertTrue(config.offHeap("cache-eu"));
        assertTrue(config.offHeap("prices"));
        assertFalse(config.offHeap("orders"));
    }

    @Test
    void aPatternNeverMatchesLegiosOwnMaps() {
        LegioConfig config = LegioConfig.builder().offHeapMaps("*").build();
        assertTrue(config.offHeap("orders"));
        assertFalse(config.offHeap(LegioConfig.RESERVED_MAP_PREFIX + ".files"));
    }

    @Test
    void readsTheEnvironment() {
        LegioConfig config = LegioConfig.builder()
                .environment(Map.of("LEGIO_OFFHEAP_MAPS", " cache-* , prices ,", "LEGIO_OFFHEAP_MAX_BYTES", "64m"))
                .build();
        assertEquals(java.util.List.of("cache-*", "prices"), config.offHeapMaps());
        assertEquals(64L << 20, config.offHeapMaxBytes());
    }

    @Test
    void refusesALimitThatIsNotPositive() {
        assertThrows(IllegalArgumentException.class, () -> LegioConfig.builder().offHeapMaxBytes(0));
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().environment(Map.of("LEGIO_OFFHEAP_MAX_BYTES", "-1")));
    }

    @Test
    void aNodeWithoutTheModuleSaysWhatIsMissing() {
        int port = TestPorts.free(1)[0];
        LegioException e = assertThrows(
                LegioException.class,
                () -> LegioNode.start(LegioConfig.builder()
                        .clusterName("offheap-missing-" + port)
                        .bindAddress("127.0.0.1")
                        .port(port)
                        .portAutoIncrement(false)
                        .multicast(false)
                        .banner(false)
                        .persistIdentity(false)
                        .offHeapMaps("cache")
                        .build()));
        assertTrue(e.getMessage().contains("io.fginc.legio:legio-offheap"), e.getMessage());
    }
}
