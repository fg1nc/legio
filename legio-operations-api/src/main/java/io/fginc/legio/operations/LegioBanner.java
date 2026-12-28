package io.fginc.legio.operations;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

/// The Legio logo in a frame, with named values under it: the start banner of a member and the answer
/// of the launchers to `--version`. Plain ASCII so every console shows it.
public final class LegioBanner {
    private LegioBanner() {}

    /** A legionary with his scutum and pilum, then the name and the motto. Columns before {@link #FIGURE_WIDTH}: the figure. */
    private static final String LOGO = """
                    _,|||||||,_      ^
                   /===========\\     |
                   |_|  o o  |_|     |         _      _____   ____  ___   ___
                     \\   =   /       |        | |    | ____| / ___||_ _| / _ \\
                .-----\\_____/-----.  |        | |    |  _|  | |  _  | | | | | |
                | .-------------. |--+        | |___ | |___ | |_| | | | | |_| |
                | |   S P Q R   | |  |        |_____||_____| \\____||___| \\___/
                | |   --<O>--   | |  |    ==========================================
                | |    /   \\    | |  |                 Divide et impera
                | '-------------' |  |    distributed map & compute grid for the JVM
                '-----------------'  |
                     |_|   |_|       |
            """;

    /** Width of the legionary in {@link #LOGO}; the name starts after it. */
    private static final int FIGURE_WIDTH = 26;

    /** Columns between the borders of the frame; a longer line widens it. */
    private static final int MIN_INNER_WIDTH = 74;

    private static final String RESET = "\u001b[0m";
    private static final String BOLD_CYAN = "\u001b[1;36m";
    private static final String BOLD_YELLOW = "\u001b[1;33m";
    private static final String DIM = "\u001b[2m";

    private static final DateTimeFormatter BUILT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss xxx");

    /// What a launcher prints for `--version`. The first line, `<program> <version>`, is for scripts; the
    /// banner follows, with the build time, the runtime (JVM or native executable) and the system.
    ///
    /// @param program the command's name
    /// @param version its version
    /// @param color whether to add ANSI colors to the banner
    /// @return the lines, without a final line break
    public static String version(String program, String version, boolean color) {
        var fields = new LinkedHashMap<String, String>();
        fields.put("version", version);
        fields.put("built", buildTime().map(LegioBanner::builtAt).orElse("unknown"));
        fields.put("runtime", runtime());
        fields.put("system", System.getProperty("os.name") + " " + System.getProperty("os.arch"));
        return program + " " + version + "\n" + render(fields, color);
    }

    /// Draws the logo and the values in their frame.
    ///
    /// @param fields the values by name, in display order
    /// @param color whether to add ANSI colors
    /// @return the lines, without a final line break
    public static String render(Map<String, String> fields, boolean color) {
        List<String> logo = LOGO.lines().toList();
        int inner = MIN_INNER_WIDTH;
        for (String line : logo) inner = Math.max(inner, line.length() + 2);
        for (var field : fields.entrySet())
            inner = Math.max(inner, field(field, false).length() + 2);

        StringBuilder text = new StringBuilder();
        border(text, color, '.', '=', inner);
        framed(text, color, inner, 0, "");
        for (String line : logo) framed(text, color, inner, line.length(), logoLine(color, line));
        framed(text, color, inner, 0, "");
        border(text, color, '+', '-', inner);
        for (var field : fields.entrySet())
            framed(text, color, inner, field(field, false).length(), field(field, color));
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

    /** From {@code build.properties}, which only the jar and the native executable hold; empty from classes. */
    private static Optional<Instant> buildTime() {
        try (InputStream in = LegioBanner.class.getResourceAsStream("build.properties")) {
            if (in == null) return Optional.empty();
            Properties build = new Properties();
            build.load(in);
            return Optional.of(Instant.parse(build.getProperty("time")));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String runtime() {
        // Set in a GraalVM native executable only.
        boolean compiled = System.getProperty("org.graalvm.nativeimage.imagecode") != null;
        String vendor = System.getProperty("java.vendor", "");
        return (compiled ? "native executable, Java " : "JVM, Java ")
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

    private static String field(Map.Entry<String, String> field, boolean color) {
        return "   " + styled(color, DIM, String.format("%-8s", field.getKey())) + " " + field.getValue();
    }

    private static String styled(boolean color, String ansi, String text) {
        return color ? ansi + text + RESET : text;
    }
}
