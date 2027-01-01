package io.fginc.legio.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.ZoneId;
import java.util.Map;
import org.junit.jupiter.api.Test;

class LegioBannerTest {
    private static final String IMAGE_CODE = "org.graalvm.nativeimage.imagecode";

    @Test
    void pairedFieldsAndWrappedValuesShareColumns() {
        var fields = new java.util.LinkedHashMap<String, String>();
        fields.put("edition", "Community");
        fields.put("version", "1.2.3");
        fields.put("system", "Mac OS X aarch64");
        fields.put("runtime", "JVM, Java 27");
        fields.put("binary", "/" + "a".repeat(92) + "/bin/legio");
        fields.put("profiles", "default");
        String plain = LegioBanner.render(fields, false);
        var lines =
                plain.lines().dropWhile(line -> !line.startsWith("+")).skip(1).toList();
        assertTrue(lines.get(0).startsWith("|   edition    Community          -  version  1.2.3 "));
        assertTrue(lines.get(1).startsWith("|   system     Mac OS X aarch64   -  runtime  JVM, Java 27 "));
        assertTrue(lines.get(2).startsWith("|   binary     /" + "a".repeat(92) + "/"));
        assertTrue(lines.get(3).startsWith("|              bin/legio "));
        assertTrue(lines.get(4).startsWith("|   profiles   default "));
        assertTrue(plain.lines().allMatch(line -> line.length() == 114), plain);
        String colored = LegioBanner.render(fields, true);
        assertTrue(colored.contains("\033[1;36mCommunity"));
        assertEquals(plain, colored.replaceAll("\033\\[[0-9;]*m", ""));
    }

    @Test
    void longStartupValuesKeepTheFrameAndCannotInjectTerminalCodes() {
        var fields = Map.of(
                "binary",
                "/long path/".repeat(12) + "launcher\n\033[31m",
                "options",
                "--port=5701 ".repeat(9) + "--ui=false");
        String plain = LegioBanner.render(fields, false);
        assertTrue(plain.lines().allMatch(line -> line.length() == 114), plain);
        assertTrue(plain.contains("launcher??[31m"));
        assertTrue(plain.contains("--ui=false"));
        assertEquals(plain, LegioBanner.render(fields, true).replaceAll("\033\\[[0-9;]*m", ""));
    }

    @Test
    void theLegionaryKeepsItsSpacingAndColors() {
        String plain = LegioBanner.render(Map.of(), false);
        String colored = LegioBanner.render(Map.of(), true);
        assertTrue(plain.contains("|" + " ".repeat(44) + "^ "));
        assertTrue(plain.contains("|" + " ".repeat(27) + "_,|||||||,_      |"));
        assertTrue(plain.contains("| .-------------. |--+        |_____||_____| \\____||___| \\___/"));
        assertTrue(plain.lines().allMatch(line -> line.length() == 114));
        assertTrue(colored.contains("\u001b[1;33m        _,|||||||,_      |"));
        assertTrue(colored.contains("\u001b[1;36m                 Divide et impera"));
        assertEquals(plain, colored.replaceAll("\u001b\\[[0-9;]*m", ""));
    }

    /** The Enterprise banner draws its own logo on the same rows, so both editions read alike. */
    @Test
    void theLogoTakesThirteenRowsWithTheNameTheRuleAndTheMottoApart() {
        var rows = LegioBanner.render(Map.of(), false).lines().toList();
        assertEquals(13 + 5, rows.size());
        var text = rows.stream().map(row -> row.substring(46, 94).strip()).toList();
        assertEquals("_      _____   ____  ___   ___", text.get(4));
        assertEquals("|_____||_____| \\____||___| \\___/", text.get(8));
        assertEquals("", text.get(9));
        assertEquals("=".repeat(42), text.get(10));
        assertEquals("", text.get(11));
        assertEquals("Divide et impera", text.get(12));
        assertEquals("distributed map & compute grid for the JVM", text.get(13));
        assertEquals("", text.get(14));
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
        assertTrue(version.contains("-+\n|   edition    Community "), version);
    }

    @Test
    void theRuntimeTellsANativeExecutableFromAJvm() {
        assertTrue(LegioBanner.version("legio", "1.2.3", false).contains("-  runtime  JVM, Java "));
        System.setProperty(IMAGE_CODE, "runtime");
        try {
            String version = LegioBanner.version("legio", "1.2.3", false);
            assertTrue(version.startsWith("legio 1.2.3\n.==="), version);
            assertTrue(version.contains("-  runtime  native executable, Java "), version);
        } finally {
            System.clearProperty(IMAGE_CODE);
        }
    }
}
