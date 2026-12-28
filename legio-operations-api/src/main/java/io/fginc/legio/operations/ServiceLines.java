package io.fginc.legio.operations;

import io.fginc.legio.api.Services.Event;
import java.util.List;
import java.util.Optional;
import java.util.ServiceLoader;

/** Shared formatting for terminal commands and HTTP text/JSON reports. */
public final class ServiceLines {
    private ServiceLines() {}

    public static String quote(String text) {
        return renderer().quote(text);
    }

    /** Legacy command output is computed from the same views in both launchers. */
    public static String indexes(
            io.fginc.legio.api.Legio client, String map, String operation, String path, String type, boolean json)
            throws java.io.IOException, InterruptedException {
        return renderer().indexes(client, map, operation, path, type, json);
    }

    public static String size(long bytes) {
        return renderer().size(bytes);
    }

    public static String deployment(String id, boolean created, boolean json) {
        return renderer().deployment(id, created, json);
    }

    public static String backup(io.fginc.legio.api.Administration.Backup info, boolean json) {
        return renderer().backup(info, json);
    }

    public static String set(List<String> values, boolean json) {
        return renderer().set(values, json);
    }

    public static String event(Event e, boolean json) {
        return renderer().event(e, json);
    }

    public static void append(StringBuilder out, String s) {
        renderer().append(out, s);
    }

    /** Provider of the command views. The launcher includes the legio-render module. */
    public interface Renderer {
        String quote(String text);

        String indexes(
                io.fginc.legio.api.Legio client, String map, String operation, String path, String type, boolean json)
                throws java.io.IOException, InterruptedException;

        String size(long bytes);

        String deployment(String id, boolean created, boolean json);

        String backup(io.fginc.legio.api.Administration.Backup info, boolean json);

        String set(List<String> values, boolean json);

        String event(Event e, boolean json);

        void append(StringBuilder out, String s);
    }

    private static final Optional<Renderer> PROVIDER =
            ServiceLoader.load(Renderer.class, Renderer.class.getClassLoader()).findFirst();

    private static Renderer renderer() {
        return PROVIDER.orElseThrow(() -> new IllegalStateException(
                "Command output requires io.fginc.legio:legio-render on the class path or module path"));
    }
}
