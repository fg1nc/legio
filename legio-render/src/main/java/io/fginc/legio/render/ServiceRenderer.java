package io.fginc.legio.render;

import io.fginc.legio.api.Services.Event;
import io.fginc.legio.operations.ServiceLines;
import java.util.List;
import java.util.stream.Collectors;

/** Shared formatting for terminal commands and HTTP text/JSON reports. */
public final class ServiceRenderer implements ServiceLines.Renderer {

    @Override
    public String quote(String text) {
        if (text == null) return "null";
        var out = new StringBuilder();
        append(out, text);
        return out.toString();
    }

    /** Legacy command output is computed from the same views in both launchers. */
    @Override
    public String indexes(
            io.fginc.legio.api.Legio client, String map, String operation, String path, String type, boolean json)
            throws java.io.IOException, InterruptedException {
        switch (operation) {
            case "add" ->
                client.admin()
                        .changeIndex(
                                map,
                                path,
                                io.fginc.legio.api.Administration.IndexType.valueOf(
                                        type.toUpperCase(java.util.Locale.ROOT)));
            case "drop" -> client.admin().changeIndex(map, path, null);
            case "list" -> {}
            default -> throw new IllegalArgumentException("Unknown index operation");
        }
        return client.observe().indexes(map).stream()
                .map(index -> json
                        ? "{\"path\":" + quote(index.path()) + ",\"type\":" + quote(index.type()) + "}"
                        : index.path() + " " + index.type())
                .sorted()
                .collect(Collectors.joining(json ? "," : "\n", json ? "[" : "", json ? "]" : ""));
    }

    @Override
    public String size(long bytes) {
        if (bytes < 1024) {
            return bytes + " B";
        }
        double kb = bytes / 1024.0;
        return kb < 1024
                ? String.format(java.util.Locale.ROOT, "%.1f KiB", kb)
                : String.format(java.util.Locale.ROOT, "%.1f MiB", kb / 1024);
    }

    @Override
    public String deployment(String id, boolean created, boolean json) {
        return json
                ? "{\"id\":" + quote(id) + ",\"created\":" + created + "}"
                : id + (created ? " deployed" : " already deployed");
    }

    @Override
    public String backup(io.fginc.legio.api.Administration.Backup info, boolean json) {
        if (json)
            return "{\"name\":" + quote(info.name()) + ",\"directory\":" + quote(info.directory())
                    + ",\"createdAt\":" + quote(info.createdAt().toString()) + ",\"partitions\":" + info.partitions()
                    + ",\"maps\":" + set(info.maps(), true) + ",\"entries\":" + info.entries()
                    + ",\"bytes\":" + info.bytes() + ",\"millis\":"
                    + info.took().toMillis() + "}";
        return info.name() + "  " + info.entries() + (info.entries() == 1 ? " entry  " : " entries  ")
                + size(info.bytes()) + "  " + info.maps() + "  " + info.directory() + "  "
                + info.took().toMillis() + " ms";
    }

    @Override
    public String set(List<String> values, boolean json) {
        if (!json) return values.isEmpty() ? "(empty)" : String.join("\n", values);
        return values.stream().map(this::quote).collect(Collectors.joining(",", "[", "]"));
    }

    @Override
    public String event(Event e, boolean json) {
        return switch (e.kind()) {
            case MESSAGE ->
                json
                        ? "{\"type\":\"MESSAGE\",\"sequence\":" + (e.cursor() - 1) + ",\"message\":" + quote(e.value())
                                + "}"
                        : (e.cursor() - 1) + " " + quote(e.value());
            case LOST ->
                json
                        ? "{\"type\":\"EventsLost\",\"partition\":" + e.partition() + ",\"count\":" + e.count() + "}"
                        : "EventsLost partition=" + e.partition() + " count=" + e.count();
            default ->
                json
                        ? "{\"type\":\"" + e.kind() + "\",\"key\":" + quote(e.key()) + ",\"oldValue\":"
                                + quote(e.oldValue()) + ",\"newValue\":" + quote(e.value()) + "}"
                        : e.kind() + " " + quote(e.key()) + " " + quote(e.oldValue()) + " -> " + quote(e.value());
        };
    }

    @Override
    public void append(StringBuilder out, String s) {
        out.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }
}
