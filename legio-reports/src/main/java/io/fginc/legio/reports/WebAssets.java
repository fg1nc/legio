package io.fginc.legio.reports;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Files shared by the web console of {@code legio-server} and the local page of
 * {@code legio-console --ui}, embedded under {@code io/fginc/legio/reports/ui/}: the style sheet
 * ({@code app.css}), network diagram ({@code network.js}) and
 * shared views and helpers ({@code common.js}, {@code cp.js}, {@code event-log.js}, {@code observatory.js}, {@code observatory.css}
 * and {@code icons.css}), and the page "À propos" ({@code about.js}, {@code legionnaire.png}). The colors, fonts and icon come from a {@link WebTheme}. Each page serves them under
 * {@code /ui/}, next to its own files, so that both look the same and render the same
 * {@code info --json} document the same way.
 */
public final class WebAssets {

    /** The shared files, served by name. */
    public static final List<String> SHARED = List.of(
            "about.js",
            "map-explorer.js",
            "app.css",
            "doctor.html",
            "common.js",
            "compute-monitor.js",
            "durable-batches.js",
            "workflow-file.js",
            "workflow-monitor.js",
            "network.js",
            "flow.js",
            "cp.js",
            "event-log.js",
            "icons.css",
            "legionnaire.png",
            "observatory.css",
            "observatory.js");

    private static final String DIRECTORY = "/io/fginc/legio/reports/ui/";

    private WebAssets() {}

    /**
     * Reads the shared files and those of {@code theme}.
     *
     * @throws UncheckedIOException when one is missing from the jar
     */
    public static Map<String, byte[]> shared(WebTheme theme) {
        Map<String, byte[]> content =
                new HashMap<>(read(SHARED, name -> WebAssets.class.getResourceAsStream(DIRECTORY + name)));
        content.putAll(read(theme.files(), name -> WebAssets.class.getResourceAsStream(theme.directory() + name)));
        return Map.copyOf(content);
    }

    /**
     * Reads {@code names}, each opened by {@code open}. A named module only lets its own classes
     * read its resources, so the caller opens them, with a lambda of its own:
     * {@code name -> WebUi.class.getResourceAsStream("/io/fginc/legio/server/ui/" + name)}.
     *
     * @param open the file's content, or null when it is missing
     * @throws UncheckedIOException when one is missing
     */
    public static Map<String, byte[]> read(List<String> names, Function<String, InputStream> open) {
        Map<String, byte[]> content = new HashMap<>();
        for (String name : names) {
            try (InputStream in = open.apply(name)) {
                if (in == null) {
                    throw new IOException("Web console file missing from the jar: " + name);
                }
                content.put(name, in.readAllBytes());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return Map.copyOf(content);
    }

    /** The {@code Content-Type} of a served file, from its extension. */
    public static String contentType(String name) {
        String extension = name.substring(name.lastIndexOf('.') + 1);
        return switch (extension) {
            case "html" -> "text/html; charset=utf-8";
            case "css" -> "text/css; charset=utf-8";
            case "js" -> "text/javascript; charset=utf-8";
            case "png" -> "image/png";
            case "svg" -> "image/svg+xml";
            case "woff2" -> "font/woff2";
            default -> "application/octet-stream";
        };
    }
}
