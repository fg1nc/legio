package io.fginc.legio.reports;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.Member;
import io.fginc.legio.operations.LegioBanner;
import java.io.Console;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The ASCII banner logged when a node starts. Plain ASCII so every console shows it; ANSI colors
 * only on an interactive terminal, by
 * {@code LEGIO_LOG_COLOR=auto|always|never} (default {@code auto}) and {@code NO_COLOR}.
 */
public final class Banner implements ClusterInfo.Renderer {
    private static final ScopedValue<Supplier<Map<String, String>>> STARTUP = ScopedValue.newInstance();

    public Banner() {}

    /** Additional fields for the launcher starting this member, isolated from other members in this JVM. */
    public static ScopedValue.Carrier startup(Supplier<Map<String, String>> fields) {
        return ScopedValue.where(STARTUP, fields);
    }

    static Map<String, String> startupFields() {
        if (!STARTUP.isBound()) return Map.of();
        var fields = new LinkedHashMap<>(STARTUP.get().get());
        Runtime heap = Runtime.getRuntime();
        fields.put(
                "memory",
                ClusterInfoText.bytes(heap.freeMemory()) + " free / "
                        + ClusterInfoText.bytes(heap.totalMemory()) + " total / "
                        + ClusterInfoText.bytes(heap.maxMemory()) + " max");
        return fields;
    }

    @Override
    public int priority() {
        return -1;
    }

    @Override
    public String cluster(ClusterInfo snapshot) {
        return ClusterInfoText.render(snapshot);
    }

    /** The banner, colored when {@link #colors} says so for this process. */
    @Override
    public String banner(
            String clusterName, Member self, String version, Optional<Instant> built, Optional<Boolean> colorOverride) {
        boolean color = colorOverride.orElseGet(Banner::autoColor);
        return render(clusterName, self, version, built, color);
    }

    private static boolean autoColor() {
        Map<String, String> env = new HashMap<>(System.getenv());
        // A launcher's --log-color option: it cannot change the environment.
        String option = System.getProperty("LEGIO_LOG_COLOR");
        if (option != null) env.put("LEGIO_LOG_COLOR", option);
        return colors(env, isTerminal());
    }

    static String render(String clusterName, Member self, String version, Optional<Instant> built, boolean color) {
        var fields = new LinkedHashMap<String, String>();
        fields.put("edition", LegioBanner.EDITION);
        fields.put("version", version);
        fields.putAll(LegioBanner.environment());
        built.ifPresent(time -> fields.put("built", LegioBanner.builtAt(time)));
        fields.putAll(startupFields());
        fields.put("cluster", clusterName);
        fields.put("member", self.toString());
        fields.put("role", role(self));
        // On a line of its own, after the prefix of the log.
        return "\n" + LegioBanner.render(fields, color) + "\n";
    }

    /**
     * Whether to color: {@code LEGIO_LOG_COLOR} {@code always} or {@code never} decides; otherwise
     * ({@code auto}, unset, or an unknown value) only on a terminal and without a non-empty {@code NO_COLOR}.
     */
    static boolean colors(Map<String, String> env, boolean terminal) {
        String mode = env.getOrDefault("LEGIO_LOG_COLOR", "").strip();
        if (mode.equalsIgnoreCase("always")) {
            return true;
        } else if (mode.equalsIgnoreCase("never")) {
            return false;
        }
        String noColor = env.get("NO_COLOR");
        return terminal && (noColor == null || noColor.isEmpty());
    }

    /** {@code data member} or {@code lite member}. */
    static String role(Member self) {
        return self.lite() ? "lite member" : "data member";
    }

    /**
     * True when standard input and output are an interactive terminal. A console also exists when
     * they are redirected, and {@code Console.isTerminal()} tells.
     */
    private static boolean isTerminal() {
        Console console = System.console();
        return console != null && console.isTerminal();
    }
}
