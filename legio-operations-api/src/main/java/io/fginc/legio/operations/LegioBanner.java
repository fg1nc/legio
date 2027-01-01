package io.fginc.legio.operations;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

/// The Legio logo in a frame, with named values under it: the start banner of a member and the answer
/// of the launchers to `--version`. Plain ASCII so every console shows it.
public final class LegioBanner {
    private LegioBanner() {}

    /** The edition these modules are, as the {@code edition} line of the banner names it. */
    public static final String EDITION = "Community";

    /** A legionary with his scutum and pilum, then the name and the motto. Columns before {@link #FIGURE_WIDTH}: the figure. */
    private static final List<String> LOGO = loadLogo();

    private static List<String> loadLogo() {
        try (InputStream in = LegioBanner.class.getResourceAsStream("banner.txt")) {
            if (in != null) {
                var lines = new String(in.readAllBytes(), StandardCharsets.US_ASCII)
                        .lines()
                        .toList();
                if (!lines.isEmpty()) return lines;
            }
        } catch (IOException ignored) {
            // A missing or unreadable logo must not prevent a member from starting.
        }
        return List.of("   LEGIO");
    }

    /** Width of the legionary in {@link #LOGO}; the name starts after it. */
    private static final int FIGURE_WIDTH = 26;

    /** Columns between the borders of the frame; a longer line widens it. */
    private static final int MIN_INNER_WIDTH = 112;

    private static final int LOGO_WIDTH = 74;
    private static final int LABEL_WIDTH = 11; // "community" and two spaces
    private static final int VALUE_WIDTH = MIN_INNER_WIDTH - 3 - LABEL_WIDTH - 3;
    private static final int FIRST_VALUE_WIDTH = 19;

    private static final String RESET = "\u001b[0m";
    private static final String BOLD_CYAN = "\u001b[1;36m";
    private static final String BOLD_YELLOW = "\u001b[1;33m";
    private static final String DIM = "\u001b[2m";

    private static final DateTimeFormatter BUILT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss xxx");

    /// What a launcher prints for `--version`. The first line, `<program> <version>`, is for scripts; the
    /// banner follows, with the edition, the build time, the runtime (JVM or native executable) and the
    /// system.
    ///
    /// @param program the command's name
    /// @param version its version
    /// @param color whether to add ANSI colors to the banner
    /// @return the lines, without a final line break
    public static String version(String program, String version, boolean color) {
        return version(program, version, color, Map.of());
    }

    /** The version with additional, safe-to-print details supplied by the launcher. */
    public static String version(String program, String version, boolean color, Map<String, String> startup) {
        var fields = new LinkedHashMap<String, String>();
        fields.put("edition", EDITION);
        fields.put("version", version);
        fields.putAll(environment());
        fields.put("built", buildTime().map(LegioBanner::builtAt).orElse("unknown"));
        fields.putAll(startup);
        return program + " " + version + "\n" + render(fields, color);
    }

    /** System and Java runtime shared by the version and member banners. */
    public static Map<String, String> environment() {
        var fields = new LinkedHashMap<String, String>();
        fields.put("system", System.getProperty("os.name") + " " + System.getProperty("os.arch"));
        fields.put("runtime", runtime());
        return fields;
    }

    /// Draws the logo and the values in their frame.
    ///
    /// @param fields the values by name, in display order
    /// @param color whether to add ANSI colors
    /// @return the lines, without a final line break
    public static String render(Map<String, String> fields, boolean color) {
        var rows = rows(fields);
        int firstWidth = Math.max(
                FIRST_VALUE_WIDTH,
                Math.max(
                                fields.getOrDefault("edition", "").length(),
                                fields.getOrDefault("system", "").length())
                        + 2);
        int inner = MIN_INNER_WIDTH;
        for (String line : LOGO) inner = Math.max(inner, line.length() + 2);
        for (var field : rows)
            inner = Math.max(inner, field.text(false, firstWidth).length() + 3);

        StringBuilder text = new StringBuilder();
        border(text, color, '.', '=', inner);
        framed(text, color, inner, 0, "");
        String inset = " ".repeat((inner - LOGO_WIDTH) / 2);
        for (String line : LOGO)
            framed(text, color, inner, inset.length() + line.length(), inset + logoLine(color, line));
        framed(text, color, inner, 0, "");
        border(text, color, '+', '-', inner);
        for (var field : rows)
            framed(text, color, inner, field.text(false, firstWidth).length(), field.text(color, firstWidth));
        border(text, color, '\'', '=', inner);
        return text.toString().stripTrailing();
    }

    /// Formats a build time in the zone of this process, as the logs date, with its offset.
    ///
    /// @param time the build time
    /// @return the date, the time and the offset
    public static String builtAt(Instant time) {
        return builtAt(time, ZoneId.systemDefault());
    }

    static String builtAt(Instant time, ZoneId zone) {
        return BUILT.format(time.atZone(zone));
    }

    /// When these modules were built, from `build.properties`, which only the jar and the native executable
    /// hold.
    ///
    /// @return the build time; empty when running from classes
    public static Optional<Instant> buildTime() {
        try (InputStream in = LegioBanner.class.getResourceAsStream("build.properties")) {
            if (in == null) return Optional.empty();
            Properties build = new Properties();
            build.load(in);
            return Optional.of(Instant.parse(build.getProperty("time")));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private record Row(String key, String value, String secondKey, String secondValue) {
        Row(String key, String value) {
            this(key, value, "", "");
        }

        String text(boolean color, int firstWidth) {
            String label = "   " + styled(color, DIM, key) + " ".repeat(Math.max(2, LABEL_WIDTH - key.length()));
            String first = key.equals("edition") ? styled(color, BOLD_CYAN, value) : value;
            if (secondKey.isEmpty()) return label + first;
            return label + first + " ".repeat(firstWidth - value.length()) + styled(color, BOLD_CYAN, "-  ")
                    + styled(color, DIM, secondKey) + "  " + secondValue;
        }
    }

    /** Pair related fields and wrap long paths and options under their first value. */
    private static List<Row> rows(Map<String, String> fields) {
        var rows = new ArrayList<Row>();
        fields.forEach((key, raw) -> {
            if ((key.equals("version") && fields.containsKey("edition"))
                    || (key.equals("runtime") && fields.containsKey("system"))) return;
            if (key.equals("edition") && fields.containsKey("version")) {
                rows.add(new Row(key, raw, "version", fields.get("version")));
                return;
            }
            if (key.equals("system") && fields.containsKey("runtime")) {
                rows.add(new Row(key, raw, "runtime", fields.get("runtime")));
                return;
            }
            boolean path = key.equals("binary") || key.equals("server");
            String value = raw;
            if (path || key.equals("options") || key.equals("jvm")) {
                value = raw.replaceAll("[\\p{Cc}\\p{Zl}\\p{Zp}]", "?");
                while (value.length() > VALUE_WIDTH) {
                    int split = path
                            ? Math.max(
                                    value.lastIndexOf('/', VALUE_WIDTH - 1), value.lastIndexOf('\\', VALUE_WIDTH - 1))
                            : value.lastIndexOf(' ', VALUE_WIDTH);
                    int end = split > 0 ? split + (path ? 1 : 0) : VALUE_WIDTH;
                    if (Character.isHighSurrogate(value.charAt(end - 1))) end--;
                    rows.add(new Row(key, value.substring(0, end)));
                    key = "";
                    value = value.substring(path || split <= 0 ? end : end + 1);
                }
            }
            rows.add(new Row(key, value));
        });
        return rows;
    }

    /// Whether this process is a GraalVM native executable.
    ///
    /// @return false on a JVM
    public static boolean nativeExecutable() {
        return System.getProperty("org.graalvm.nativeimage.imagecode") != null;
    }

    private static String runtime() {
        String vendor = System.getProperty("java.vendor", "");
        return (nativeExecutable() ? "native executable, Java " : "JVM, Java ")
                + Runtime.version()
                + (vendor.isBlank() ? "" : " (" + vendor + ")");
    }

    /** The figure in bronze, the name and the motto in cyan. */
    private static String logoLine(boolean color, String line) {
        int split = Math.min(line.length(), FIGURE_WIDTH);
        String figure = styled(color, BOLD_YELLOW, line.substring(0, split));
        return split < line.length() ? figure + styled(color, BOLD_CYAN, line.substring(split)) : figure;
    }

    private static void border(StringBuilder text, boolean color, char corner, char edge, int inner) {
        text.append(styled(color, DIM, corner + String.valueOf(edge).repeat(inner) + corner))
                .append('\n');
    }

    /** One line between the borders. {@code width}: the columns {@code content} takes, without its color codes. */
    private static void framed(StringBuilder text, boolean color, int inner, int width, String content) {
        String side = styled(color, DIM, "|");
        text.append(side)
                .append(content)
                .append(" ".repeat(inner - width))
                .append(side)
                .append('\n');
    }

    private static String styled(boolean color, String ansi, String text) {
        return color ? ansi + text + RESET : text;
    }
}
