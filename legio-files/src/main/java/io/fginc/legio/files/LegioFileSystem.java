package io.fginc.legio.files;

import java.nio.file.ClosedFileSystemException;
import java.nio.file.FileStore;
import java.nio.file.FileSystem;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.WatchService;
import java.nio.file.attribute.UserPrincipalLookupService;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * The file trees of a cluster, seen through one node of this JVM, as a {@link FileSystem}:
 * {@code /<tree>/<path>}. Open while its node runs; {@link #close()} only detaches it from
 * {@code Path.of(URI)}, the node keeps running.
 */
public final class LegioFileSystem extends FileSystem {

    private final LegioFileSystemProvider provider;
    private final String clusterName;
    private final FileTrees trees;
    private final BooleanSupplier nodeRunning;
    private volatile boolean closed;

    LegioFileSystem(
            LegioFileSystemProvider provider, String clusterName, FileTrees trees, BooleanSupplier nodeRunning) {
        this.provider = provider;
        this.clusterName = clusterName;
        this.trees = trees;
        this.nodeRunning = nodeRunning;
    }

    public String clusterName() {
        return clusterName;
    }

    FileTrees trees() {
        return trees;
    }

    /** The tree an absolute, normalized path is in; fails on the root. */
    FileTree tree(LegioPath location) {
        ensureOpen();
        return trees.tree(location.treeName());
    }

    void ensureOpen() {
        if (!isOpen()) {
            throw new ClosedFileSystemException();
        }
    }

    @Override
    public LegioFileSystemProvider provider() {
        return provider;
    }

    /** Detaches this file system from {@code Path.of(URI)}; the node keeps running. */
    @Override
    public void close() {
        closed = true;
        provider.detach(this);
    }

    @Override
    public boolean isOpen() {
        return !closed && nodeRunning.getAsBoolean();
    }

    @Override
    public boolean isReadOnly() {
        return false;
    }

    @Override
    public String getSeparator() {
        return "/";
    }

    @Override
    public Iterable<Path> getRootDirectories() {
        return List.of(getPath("/"));
    }

    /** None: block storage is the cluster's memory, not a disk. */
    @Override
    public Iterable<FileStore> getFileStores() {
        return List.of();
    }

    @Override
    public Set<String> supportedFileAttributeViews() {
        return Set.of("basic");
    }

    @Override
    public LegioPath getPath(String first, String... more) {
        StringBuilder path = new StringBuilder(first);
        for (String m : more) {
            if (!m.isEmpty()) {
                path.append('/').append(m);
            }
        }
        return LegioPath.parse(this, path.toString());
    }

    /** {@code glob:} (with {@code *}, {@code **}, {@code ?}, {@code [...]}, <code>{a,b}</code>) or {@code regex:}. */
    @Override
    public PathMatcher getPathMatcher(String syntaxAndPattern) {
        int colon = syntaxAndPattern.indexOf(':');
        if (colon <= 0) {
            throw new IllegalArgumentException("Expected glob:<pattern> or regex:<pattern>: " + syntaxAndPattern);
        }
        String syntax = syntaxAndPattern.substring(0, colon);
        String pattern = syntaxAndPattern.substring(colon + 1);
        Pattern regex = switch (syntax.toLowerCase(Locale.ROOT)) {
            case "regex" -> Pattern.compile(pattern);
            case "glob" -> Pattern.compile(globToRegex(pattern));
            default -> throw new UnsupportedOperationException("Unknown path matcher syntax " + syntax);
        };
        return path -> regex.matcher(path.toString()).matches();
    }

    static String globToRegex(String glob) {
        StringBuilder re = new StringBuilder();
        boolean inGroup = false;
        for (int i = 0; i < glob.length(); i++) {
            char c = glob.charAt(i);
            switch (c) {
                case '*' -> {
                    if (i + 1 < glob.length() && glob.charAt(i + 1) == '*') {
                        re.append(".*");
                        i++;
                    } else {
                        re.append("[^/]*");
                    }
                }
                case '?' -> re.append("[^/]");
                case '{' -> {
                    re.append("(?:");
                    inGroup = true;
                }
                case '}' -> {
                    re.append(')');
                    inGroup = false;
                }
                case ',' -> re.append(inGroup ? "|" : ",");
                case '[' -> {
                    int end = glob.indexOf(']', i + 1);
                    if (end < 0) {
                        throw new PatternSyntaxException("unclosed [", glob, i);
                    }
                    String set = glob.substring(i + 1, end).replace("\\", "\\\\");
                    re.append('[')
                            .append(set.startsWith("!") ? "^" + set.substring(1) : set)
                            .append(']');
                    i = end;
                }
                case '\\' -> {
                    if (i + 1 < glob.length()) {
                        re.append(Pattern.quote(String.valueOf(glob.charAt(++i))));
                    }
                }
                default -> re.append(Pattern.quote(String.valueOf(c)));
            }
        }
        return re.toString();
    }

    @Override
    public UserPrincipalLookupService getUserPrincipalLookupService() {
        throw new UnsupportedOperationException("Legio files have no owner");
    }

    @Override
    public WatchService newWatchService() {
        throw new UnsupportedOperationException("Legio files cannot be watched");
    }

    @Override
    public String toString() {
        return LegioFileSystemProvider.SCHEME + "://" + clusterName;
    }
}
