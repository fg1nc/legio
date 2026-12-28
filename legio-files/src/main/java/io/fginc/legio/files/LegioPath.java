package io.fginc.legio.files;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.ProviderMismatchException;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A path of a {@link LegioFileSystem}: {@code /<tree>/<path in the tree>}, segments separated by
 * {@code /}. {@code /} is the root, listing the trees; {@code /docs} is the root of the tree
 * {@code docs}. Immutable; nothing is checked against the cluster until the path is used.
 */
final class LegioPath implements Path {

    private final LegioFileSystem fileSystem;
    private final boolean absolute;
    private final List<String> names;

    private LegioPath(LegioFileSystem fileSystem, boolean absolute, List<String> names) {
        this.fileSystem = fileSystem;
        this.absolute = absolute;
        this.names = List.copyOf(names);
    }

    static LegioPath parse(LegioFileSystem fileSystem, String path) {
        if (path.indexOf('\0') >= 0) {
            throw new InvalidPathException(path, "NUL character");
        }
        List<String> names =
                Arrays.stream(path.split("/")).filter(s -> !s.isEmpty()).toList();
        return new LegioPath(fileSystem, path.startsWith("/"), names);
    }

    /** The tree this absolute, normalized path is in; {@code null} for the root {@code /}. */
    String treeName() {
        return names.isEmpty() ? null : names.get(0);
    }

    /** Path inside the tree, {@code ""} for the tree's root. For an absolute, normalized path. */
    String treeKey() {
        return names.size() <= 1 ? "" : String.join("/", names.subList(1, names.size()));
    }

    /** This path made absolute and normalized: what operations use. */
    LegioPath location() {
        return toAbsolutePath().normalize();
    }

    static LegioPath of(Path path) {
        if (!(path instanceof LegioPath p)) {
            throw new ProviderMismatchException("Not a Legio path: " + path);
        }
        return p;
    }

    @Override
    public LegioFileSystem getFileSystem() {
        return fileSystem;
    }

    @Override
    public boolean isAbsolute() {
        return absolute;
    }

    @Override
    public LegioPath getRoot() {
        return absolute ? new LegioPath(fileSystem, true, List.of()) : null;
    }

    @Override
    public LegioPath getFileName() {
        return names.isEmpty() ? null : new LegioPath(fileSystem, false, List.of(names.get(names.size() - 1)));
    }

    @Override
    public LegioPath getParent() {
        if (names.isEmpty() || (names.size() == 1 && !absolute)) {
            return null;
        }
        return new LegioPath(fileSystem, absolute, names.subList(0, names.size() - 1));
    }

    @Override
    public int getNameCount() {
        return names.size();
    }

    @Override
    public LegioPath getName(int index) {
        return new LegioPath(fileSystem, false, List.of(names.get(index)));
    }

    @Override
    public LegioPath subpath(int beginIndex, int endIndex) {
        if (beginIndex < 0 || beginIndex >= endIndex || endIndex > names.size()) {
            throw new IllegalArgumentException("bad subpath " + beginIndex + ".." + endIndex + " of " + this);
        }
        return new LegioPath(fileSystem, false, names.subList(beginIndex, endIndex));
    }

    @Override
    public boolean startsWith(Path other) {
        if (!(other instanceof LegioPath o)
                || o.fileSystem != fileSystem
                || o.absolute != absolute
                || o.names.size() > names.size()) {
            return false;
        }
        return names.subList(0, o.names.size()).equals(o.names);
    }

    @Override
    public boolean endsWith(Path other) {
        if (!(other instanceof LegioPath o) || o.fileSystem != fileSystem || o.names.size() > names.size()) {
            return false;
        }
        if (o.absolute) {
            return equals(o);
        }
        return names.subList(names.size() - o.names.size(), names.size()).equals(o.names);
    }

    @Override
    public LegioPath normalize() {
        List<String> out = new ArrayList<>();
        for (String n : names) {
            if (n.equals(".")) {
                continue;
            }
            if (n.equals("..")) {
                if (!out.isEmpty() && !out.get(out.size() - 1).equals("..")) {
                    out.remove(out.size() - 1);
                    continue;
                }
                if (absolute) {
                    continue; // ".." of the root is the root
                }
            }
            out.add(n);
        }
        return new LegioPath(fileSystem, absolute, out);
    }

    @Override
    public LegioPath resolve(Path other) {
        LegioPath o = of(other);
        if (o.absolute) {
            return o;
        }
        if (o.names.isEmpty()) {
            return this;
        }
        List<String> joined = new ArrayList<>(names);
        joined.addAll(o.names);
        return new LegioPath(fileSystem, absolute, joined);
    }

    @Override
    public LegioPath resolve(String other) {
        return resolve(parse(fileSystem, other));
    }

    @Override
    public LegioPath relativize(Path other) {
        LegioPath o = of(other);
        if (o.absolute != absolute) {
            throw new IllegalArgumentException("Both paths must be absolute, or both relative: " + this + ", " + o);
        }
        int common = 0;
        while (common < names.size()
                && common < o.names.size()
                && names.get(common).equals(o.names.get(common))) {
            common++;
        }
        List<String> rel = new ArrayList<>();
        for (int i = common; i < names.size(); i++) {
            rel.add("..");
        }
        rel.addAll(o.names.subList(common, o.names.size()));
        return new LegioPath(fileSystem, false, rel);
    }

    /** {@code legio://<cluster>/<tree>/<path>}, which {@code Path.of(URI)} turns back into this path. */
    @Override
    public URI toUri() {
        try {
            return new URI(
                    LegioFileSystemProvider.SCHEME,
                    fileSystem.clusterName(),
                    location().toString(),
                    null,
                    null);
        } catch (URISyntaxException e) {
            throw new IllegalStateException("Cluster name not usable in a URI: " + fileSystem.clusterName(), e);
        }
    }

    @Override
    public LegioPath toAbsolutePath() {
        return absolute ? this : new LegioPath(fileSystem, true, names);
    }

    @Override
    public LegioPath toRealPath(LinkOption... options) throws IOException {
        LegioPath real = location();
        fileSystem.provider().checkAccess(real);
        return real;
    }

    @Override
    public WatchKey register(WatchService watcher, WatchEvent.Kind<?>[] events, WatchEvent.Modifier... modifiers) {
        throw new UnsupportedOperationException("Legio files cannot be watched");
    }

    @Override
    public int compareTo(Path other) {
        return toString().compareTo(of(other).toString());
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof LegioPath p
                && p.fileSystem == fileSystem
                && p.absolute == absolute
                && p.names.equals(names);
    }

    @Override
    public int hashCode() {
        return names.hashCode() * 31 + (absolute ? 1 : 0);
    }

    @Override
    public String toString() {
        return (absolute ? "/" : "") + String.join("/", names);
    }
}
