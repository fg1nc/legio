package io.fginc.legio.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.ZoneId;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class LegioBannerTest {
    private static final String IMAGE_CODE = "org.graalvm.nativeimage.imagecode";

    @Test
    void theLegionaryKeepsItsSpacingAndColors() {
        String plain = LegioBanner.render(Map.of(), false);
        String colored = LegioBanner.render(Map.of(), true);
        assertTrue(plain.contains("|        _,|||||||,_      ^"));
        assertTrue(plain.contains("| |   S P Q R   | |  |        |_____||_____| \\____||___| \\___/"));
        String wordmark =
                plain.lines().map(line -> line.substring(27, 75).strip()).collect(Collectors.joining("\n"));
        assertTrue(wordmark.contains("==========\n\nDivide et impera"));
        assertTrue(plain.lines().allMatch(line -> line.length() == 76));
        assertTrue(colored.contains("\u001b[1;33m        _,|||||||,_      ^"));
        assertTrue(colored.contains("\u001b[1;36m                 Divide et impera"));
        assertEquals(plain, colored.replaceAll("\u001b\\[[0-9;]*m", ""));
    }

    @Test
    void theBuildTimeIsShownInTheZoneOfTheProcess() {
        Instant time = Instant.parse("2026-12-24T09:20:41Z");
        assertEquals("2026-12-24 10:20:41 +01:00", LegioBanner.builtAt(time, ZoneId.of("Europe/Paris")));
        assertEquals("2026-12-24 09:20:41 +00:00", LegioBanner.builtAt(time, ZoneId.of("UTC")));
    }

    @Test
    void theEditionIsTheFirstValueOfTheVersion() {
        String version = LegioBanner.version("legio", "1.2.3", false);
        assertTrue(version.contains("-+\n|   edition  Community "), version);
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
