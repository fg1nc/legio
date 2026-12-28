package io.fginc.legio.operations;

import io.fginc.legio.api.Observation.*;
import java.util.Optional;
import java.util.ServiceLoader;

/** Render the same typed result for both command launchers and HTTP reports. */
public final class MapLines {
    private MapLines() {}

    public static String maps(Catalog info, boolean json) {
        return renderer().maps(info, json);
    }

    public static String stats(String name, Counters s, boolean json) {
        return renderer().stats(name, s, json);
    }

    public static String page(Listing listing, boolean json) {
        return renderer().page(listing, json);
    }

    /** Provider of the command views. The launcher includes the legio-render module. */
    public interface Renderer {
        String maps(Catalog info, boolean json);

        String stats(String name, Counters s, boolean json);

        String page(Listing listing, boolean json);
    }

    private static final Optional<Renderer> PROVIDER =
            ServiceLoader.load(Renderer.class, Renderer.class.getClassLoader()).findFirst();

    private static Renderer renderer() {
        return PROVIDER.orElseThrow(() -> new IllegalStateException(
                "Command output requires io.fginc.legio:legio-render on the class path or module path"));
    }
}
