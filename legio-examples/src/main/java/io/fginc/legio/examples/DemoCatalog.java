package io.fginc.legio.examples;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Join the French tutorial table shipped in the jar with the launcher's allowlist. */
final class DemoCatalog {
    private static final Pattern ROW =
            Pattern.compile("^\\| `([a-z0-9-]+)` \\| `(\\w+\\.\\w+)` \\| (.+) \\| ([^|]+) \\|$", Pattern.MULTILINE);

    record Entry(String id, String theme, String type, String summary, String duration) {
        String source() throws IOException {
            return resource("sources/" + type.replace('.', '/') + ".java");
        }
    }

    private DemoCatalog() {}

    static Map<String, Entry> read() throws IOException {
        var entries = new LinkedHashMap<String, Entry>();
        var rows = ROW.matcher(resource("demos.fr.md"));
        while (rows.find()) {
            String id = rows.group(1);
            String theme =
                    Demos.find(id).map(demo -> demo.theme().frenchTitle()).orElse("");
            var entry = new Entry(id, theme, rows.group(2), rows.group(3).replace("\\|", "|"), rows.group(4));
            if (entries.put(entry.id(), entry) != null) {
                throw new IOException("Duplicate demo: " + entry.id());
            }
        }
        if (!entries.keySet().equals(Demos.ALL.stream().map(Demo::name).collect(Collectors.toSet()))) {
            throw new IOException("The demo table in docs/examples/demos.fr.md must match Demos.ALL");
        }
        return entries;
    }

    static String resource(String name) throws IOException {
        try (var stream = DemoCatalog.class.getResourceAsStream("/gallery/" + name)) {
            if (stream == null) {
                throw new IOException("Missing gallery resource: " + name);
            }
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
