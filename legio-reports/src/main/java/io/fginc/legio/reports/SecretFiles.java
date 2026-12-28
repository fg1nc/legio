package io.fginc.legio.reports;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

/**
 * Secrets read from files rather than from the environment. For every {@code LEGIO_<NAME>_FILE}
 * variable, {@code LEGIO_<NAME>} takes the content of that file, without its final line break: a
 * Kubernetes Secret or a Docker secret mounted as a file then never sits in the process
 * environment, which child processes and diagnostic tools can read. Setting both forms of one
 * variable is an error. {@code LEGIO_TOKEN_FILE} stays as it is: it belongs to the {@code legio}
 * client.
 */
public final class SecretFiles {

    private static final String PREFIX = "LEGIO_";
    private static final String SUFFIX = "_FILE";
    private static final String CLIENT_TOKEN = "LEGIO_TOKEN_FILE";

    private SecretFiles() {}

    /**
     * {@code env} with each {@code LEGIO_*_FILE} replaced by the variable it names.
     *
     * @throws IllegalArgumentException when a file cannot be read, or both forms are set; the
     *                                  message names the variable, never the content
     */
    public static Map<String, String> resolve(Map<String, String> env) {
        Map<String, String> resolved = new HashMap<>(env);
        for (var entry : env.entrySet()) {
            String key = entry.getKey();
            if (key.equals(CLIENT_TOKEN)
                    || !key.startsWith(PREFIX)
                    || !key.endsWith(SUFFIX)
                    || key.length() <= PREFIX.length() + SUFFIX.length()) {
                continue;
            }
            String name = key.substring(0, key.length() - SUFFIX.length());
            String file = entry.getValue();
            if (file == null || file.isBlank()) continue;
            if (env.get(name) != null && !env.get(name).isBlank()) {
                throw new IllegalArgumentException("Set " + name + " or " + key + ", not both");
            }
            try {
                resolved.put(
                        name, withoutFinalLineBreak(Files.readString(Path.of(file.strip()), StandardCharsets.UTF_8)));
            } catch (IOException | RuntimeException e) {
                throw new IllegalArgumentException(key + ": cannot read " + file.strip(), e);
            }
            resolved.remove(key);
        }
        return Map.copyOf(resolved);
    }

    private static String withoutFinalLineBreak(String content) {
        if (content.endsWith("\r\n")) return content.substring(0, content.length() - 2);
        if (content.endsWith("\n")) return content.substring(0, content.length() - 1);
        return content;
    }
}
