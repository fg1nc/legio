package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class WebThemeTest {
    private static final Pattern SET = Pattern.compile("(--[a-z0-9-]+):");
    private static final Pattern USED = Pattern.compile("var\\((--[a-z0-9-]+)");
    private static final Pattern COLOR = Pattern.compile("(?i)(: |[ (,])(#[0-9a-f]{3,8}\\b|rgba?\\(|hsla?\\()");
    private static final String DARK = ":root[data-theme=\"dark\"]";

    /** What a theme must set, besides the member colors; the dark mode may keep the last line. */
    private static final Set<String> COLORS = Set.of(
            "--bg",
            "--panel",
            "--ink",
            "--muted",
            "--line",
            "--field",
            "--accent",
            "--on-accent",
            "--tint",
            "--side",
            "--side-ink",
            "--nav",
            "--nav-ink",
            "--ok",
            "--ok-bg",
            "--warn",
            "--warn-bg",
            "--bad",
            "--bad-bg",
            "--off",
            "--off-bg");

    private static final Set<String> COMMON =
            Set.of("--radius", "--sans", "--disp", "--mono", "--hatch", "--scrim", "--shadow");

    @Test
    void theSettingNamesTheTheme() {
        assertEquals(WebTheme.DEFAULT, WebTheme.of(null));
        assertEquals(WebTheme.DEFAULT, WebTheme.of(" "));
        assertEquals(WebTheme.NEUTRE, WebTheme.of(" Neutre "));
        var refused = assertThrows(IllegalArgumentException.class, () -> WebTheme.of("sepia"));
        assertTrue(refused.getMessage().contains("LEGIO_UI_THEME"), refused.getMessage());
        assertTrue(refused.getMessage().contains("neutre"), refused.getMessage());
    }

    @ParameterizedTest
    @EnumSource(WebTheme.class)
    void aThemeSetsEveryVariableInBothModes(WebTheme theme) {
        Map<String, byte[]> files = WebAssets.shared(theme);
        assertTrue(files.containsKey("favicon.svg"));
        String css = text(files, "theme.css");
        int dark = css.indexOf(DARK);
        assertTrue(dark > 0, "a dark mode");
        Set<String> colors = new TreeSet<>(COLORS);
        for (int i = 1; i <= 12; i++) {
            colors.add("--m" + i);
            colors.add("--m" + i + "-ink");
        }
        Set<String> all = new TreeSet<>(colors);
        all.addAll(COMMON);
        assertEquals(all, find(SET, css.substring(0, dark)), "light");
        Set<String> missing = new TreeSet<>(colors);
        missing.removeAll(find(SET, css.substring(dark)));
        assertEquals(Set.of(), missing, "dark");
        // Embedded fonts only.
        var urls = Pattern.compile("url\\(\"([^\"]+)\"\\)").matcher(css);
        while (urls.find()) assertTrue(files.containsKey(urls.group(1)), urls.group(1));
    }

    @Test
    void theOtherSheetsOnlyUseTheVariables() {
        Map<String, byte[]> files = WebAssets.shared(WebTheme.DEFAULT);
        Set<String> known = find(SET, text(files, "theme.css"));
        for (String sheet : Set.of("app.css", "observatory.css")) {
            String css = text(files, sheet);
            assertFalse(COLOR.matcher(css).find(), sheet + " holds a color: move it to the themes");
            Set<String> unknown = find(USED, css);
            unknown.removeAll(known);
            unknown.removeAll(find(SET, css));
            assertEquals(Set.of(), unknown, sheet);
        }
    }

    private static String text(Map<String, byte[]> files, String name) {
        return new String(files.get(name), StandardCharsets.UTF_8);
    }

    private static Set<String> find(Pattern pattern, String css) {
        Set<String> names = new TreeSet<>();
        var matcher = pattern.matcher(css);
        while (matcher.find()) names.add(matcher.group(1));
        return names;
    }
}
