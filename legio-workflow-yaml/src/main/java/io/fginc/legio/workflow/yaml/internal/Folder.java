package io.fginc.legio.workflow.yaml.internal;

import java.io.IOException;
import java.net.URI;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.StringJoiner;

/// The directory of the members where the files of the workflows are. A path in a file starts there and cannot
/// leave it.
public final class Folder {
    /// System property giving the directory: the same files on every member, such as a shared disk or a `legio:`
    /// URI. Without it, the environment variable [#VARIABLE].
    public static final String PROPERTY = "legio.workflow.files";

    public static final String VARIABLE = "LEGIO_WORKFLOW_FILES";

    private Folder() {}

    static Path root() {
        String given = System.getProperty(PROPERTY, System.getenv(VARIABLE));
        if (given == null || given.isBlank()) {
            throw new IllegalStateException("This member has no directory for the files of workflows: set " + VARIABLE
                    + " or the system property " + PROPERTY);
        }
        return (given.startsWith("legio:") ? Path.of(URI.create(given)) : Path.of(given))
                .toAbsolutePath()
                .normalize();
    }

    /// {@return why a path of a file is refused, or null}
    public static String refusal(String path) {
        if (path.isBlank()) return "is empty";
        if (path.startsWith("/") || path.contains(":") || path.contains("\\")) {
            return "must start from the directory of the members, such as ventes/2026.csv";
        }
        for (String part : path.split("/")) {
            if (part.equals("..")) return "cannot contain '..'";
        }
        return path.chars().anyMatch(Character::isISOControl) ? "contains a control character" : null;
    }

    /// @throws IllegalArgumentException if the path leaves the directory, links included
    static Path resolve(String path) throws IOException {
        String refusal = refusal(path);
        if (refusal != null) throw new IllegalArgumentException("Path '" + path + "' " + refusal);
        var root = root();
        var file = root.resolve(path).normalize();
        if (!file.startsWith(root)) throw leaves(path);
        if (!root.getFileSystem().equals(FileSystems.getDefault()) || !Files.exists(root)) return file;
        var existing = file;
        while (!Files.exists(existing)) existing = existing.getParent();
        if (!existing.toRealPath().startsWith(root.toRealPath())) throw leaves(path);
        return file;
    }

    /// {@return the path that names a file on every member, whatever their systems: see [#resolve]}
    ///
    /// @param root as [#root] gives it
    /// @param file under `root`
    static String name(Path root, Path file) {
        var name = new StringJoiner("/");
        for (var part : root.relativize(file)) name.add(part.toString());
        return name.toString();
    }

    private static IllegalArgumentException leaves(String path) {
        return new IllegalArgumentException("Path '" + path + "' leaves the directory of the workflows");
    }
}
