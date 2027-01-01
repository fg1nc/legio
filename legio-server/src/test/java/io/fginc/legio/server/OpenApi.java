package io.fginc.legio.server;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.snakeyaml.engine.v2.api.Load;
import org.snakeyaml.engine.v2.api.LoadSettings;

/** The published HTTP contract, {@code clients/openapi.yaml}, as nested maps and lists. */
final class OpenApi {
    private OpenApi() {}

    /** The object at this path, one argument per key. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> object(String... path) throws IOException {
        var settings = LoadSettings.builder().build();
        var found = (Map<String, Object>)
                new Load(settings).loadFromString(Files.readString(Path.of("../clients/openapi.yaml")));
        for (String key : path) found = (Map<String, Object>) found.get(key);
        return found;
    }
}
