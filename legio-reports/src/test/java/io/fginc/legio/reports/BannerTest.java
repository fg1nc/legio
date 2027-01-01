package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.Member;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class BannerTest {

    private static final Member SELF = new Member("u-1", "10.0.0.5", 5701, false);

    @Test
    void builtInRendererIsDiscoveredAsAFallback() {
        var renderer = ClusterInfo.Renderer.find().orElseThrow();
        assertInstanceOf(Banner.class, renderer);
        assertEquals(-1, renderer.priority());
    }

    @Test
    void plainBannerHasNoEscapeCode() {
        String banner = Banner.render("prod", SELF, "dev", java.util.Optional.empty(), false);
        assertFalse(banner.contains("\u001b"));
        assertTrue(banner.contains("-+\n|   edition    Community "), banner);
        assertTrue(banner.contains("-  version  dev "), banner);
        assertTrue(banner.contains("-  runtime  JVM, Java "), banner);
        assertTrue(banner.contains("\n|   cluster    prod "));
        assertTrue(banner.contains("\n|   role       data member "));
        assertTrue(banner.contains("_,|||||||,_"), banner);
        assertTrue(banner.contains("S P Q R"), banner);
        assertTrue(banner.contains("|_____||_____| \\____||___| \\___/ "), banner);
    }

    @Test
    void theFrameIsClosedAndWidensForALongValue() {
        for (String cluster : List.of("prod", "c".repeat(120))) {
            List<String> lines = Banner.render(cluster, SELF, "dev", java.util.Optional.empty(), false)
                    .lines()
                    .skip(1)
                    .toList();
            int width = lines.getFirst().length();
            assertTrue(lines.stream().allMatch(line -> line.length() == width), String.join("\n", lines));
            assertTrue(lines.stream().anyMatch(line -> line.contains(cluster)));
        }
    }

    @Test
    void coloredBannerKeepsTheSameTextOnceCodesAreRemoved() {
        String colored = Banner.render("prod", SELF, "dev", java.util.Optional.empty(), true);
        assertTrue(colored.contains("\u001b[1;36m"));
        assertTrue(colored.contains("\u001b[1;33m"));
        assertEquals(
                Banner.render("prod", SELF, "dev", java.util.Optional.empty(), false),
                colored.replaceAll("\u001b\\[[0-9;]*m", ""));
    }

    @Test
    void theBuildLineIsThereOnlyWhenTheBuildTimeIsKnown() {
        String banner = Banner.render("prod", SELF, "dev", java.util.Optional.empty(), false);
        assertFalse(banner.contains("\n|   built      "), banner);
        assertTrue(Banner.render("prod", SELF, "1.2", java.util.Optional.of(Instant.EPOCH), false)
                .contains("\n|   built      "));
    }

    @Test
    void colorsFollowTheSameRuleAsTheConsoleLogs() {
        assertTrue(Banner.colors(Map.of(), true));
        assertFalse(Banner.colors(Map.of(), false));
        assertFalse(Banner.colors(Map.of("NO_COLOR", "1"), true));
        assertTrue(Banner.colors(Map.of("NO_COLOR", ""), true));
        assertTrue(Banner.colors(Map.of("LEGIO_LOG_COLOR", "always", "NO_COLOR", "1"), false));
        assertFalse(Banner.colors(Map.of("LEGIO_LOG_COLOR", "NEVER"), true));
        assertTrue(Banner.colors(Map.of("LEGIO_LOG_COLOR", "auto"), true));
    }
}
