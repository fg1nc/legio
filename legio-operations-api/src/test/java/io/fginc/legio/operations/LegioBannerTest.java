package io.fginc.legio.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.ZoneId;
import org.junit.jupiter.api.Test;

class LegioBannerTest {
    private static final String IMAGE_CODE = "org.graalvm.nativeimage.imagecode";

    @Test
    void theBuildTimeIsShownInTheZoneOfTheProcess() {
        Instant time = Instant.parse("2026-12-24T09:20:41Z");
        assertEquals("2026-12-24 10:20:41 +01:00", LegioBanner.builtAt(time, ZoneId.of("Europe/Paris")));
        assertEquals("2026-12-24 09:20:41 +00:00", LegioBanner.builtAt(time, ZoneId.of("UTC")));
    }

    @Test
    void theRuntimeTellsANativeExecutableFromAJvm() {
        assertTrue(LegioBanner.version("legio", "1.2.3", false).contains("|   runtime  JVM, Java "));
        System.setProperty(IMAGE_CODE, "runtime");
        try {
            String version = LegioBanner.version("legio", "1.2.3", false);
            assertTrue(version.startsWith("legio 1.2.3\n.==="), version);
            assertTrue(version.contains("|   runtime  native executable, Java "), version);
        } finally {
            System.clearProperty(IMAGE_CODE);
        }
    }
}
