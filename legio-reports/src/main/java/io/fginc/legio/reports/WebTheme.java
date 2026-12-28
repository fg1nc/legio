package io.fginc.legio.reports;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * The look of the web pages: everything that changes with the theme is in {@code ui/themes/<name>/}
 * and served under {@code /ui/} like the other files ({@link WebAssets}). {@code theme.css} sets the
 * colors, fonts and radii as CSS variables, for the light and the dark mode; {@code favicon.svg} is
 * the mark; fonts are embedded, so that the pages work offline.
 *
 * <p>To add a theme, copy the directory of an existing one, change its values and add a constant
 * here with its fonts. The variables must stay the same.
 */
public enum WebTheme {
    /** Grey surfaces and one quiet blue. */
    NEUTRE("instrument-sans.woff2", "spline-sans-mono.woff2");

    /** The theme without a setting. */
    public static final WebTheme DEFAULT = NEUTRE;

    /** The variable that names the theme. */
    public static final String VARIABLE = "LEGIO_UI_THEME";

    private final List<String> files;

    WebTheme(String... fonts) {
        var all = new ArrayList<>(List.of("theme.css", "favicon.svg"));
        all.addAll(List.of(fonts));
        files = List.copyOf(all);
    }

    /**
     * The theme named by {@code LEGIO_UI_THEME}, case ignored; {@link #DEFAULT} when unset or blank.
     *
     * @throws IllegalArgumentException for an unknown name, with the known ones
     */
    public static WebTheme of(String setting) {
        if (setting == null || setting.isBlank()) return DEFAULT;
        for (WebTheme theme : values()) {
            if (theme.id().equalsIgnoreCase(setting.strip())) return theme;
        }
        throw new IllegalArgumentException(VARIABLE + ": unknown theme '" + setting + "', expected "
                + choices().replace("|", " or "));
    }

    /** Every name, separated by {@code |}, for the help of the launchers. */
    public static String choices() {
        return Arrays.stream(values()).map(WebTheme::id).collect(Collectors.joining("|"));
    }

    /** The name in the setting and of the directory. */
    public String id() {
        return name().toLowerCase(Locale.ROOT);
    }

    List<String> files() {
        return files;
    }

    String directory() {
        return "/io/fginc/legio/reports/ui/themes/" + id() + "/";
    }
}
