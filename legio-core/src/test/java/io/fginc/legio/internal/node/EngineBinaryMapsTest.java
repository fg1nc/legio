package io.fginc.legio.internal.node;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.engine.BinaryMaps;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.List;
import org.junit.jupiter.api.Test;

class EngineBinaryMapsTest {
    @Test
    void placementNeedsAnExplicitBlockRoleInASingleScope() {
        String root = BinaryMaps.namespace(new Capability("images", 1));
        String scoped = root + "/private/";
        assertNull(EngineBinaryMaps.scopeOf(root));
        assertEquals("private", EngineBinaryMaps.scopeOf(scoped + "index"));
        assertEquals("private", EngineBinaryMaps.scopeOf(scoped + BinaryMaps.BLOCKS));
        assertTrue(EngineBinaryMaps.isBlockMap(scoped + BinaryMaps.BLOCKS));
        for (String other : List.of(
                scoped + "blocks",
                scoped + "nested/@blocks",
                root + "/@blocks",
                root + "//@blocks",
                "images/private/@blocks",
                "__legio.service-data:images/private/@blocks",
                "__legio.files/private/blocks")) {
            assertFalse(EngineBinaryMaps.isBlockMap(other), other);
        }
    }
}
