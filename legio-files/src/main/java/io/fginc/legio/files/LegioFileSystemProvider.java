package io.fginc.legio.files;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ref.WeakReference;
import java.net.URI;
import java.nio.channels.Channels;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.AccessMode;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.CopyOption;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileStore;
import java.nio.file.FileSystemAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.FileSystemNotFoundException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileAttributeView;
import java.nio.file.attribute.FileTime;
import java.nio.file.spi.FileSystemProvider;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

/**
 * The {@code legio:} scheme of {@code java.nio.file}: {@code Path.of(URI.create("legio:/docs/a.pdf"))}
 * is the file {@code a.pdf} of the tree {@code docs}, and {@code Files.copy}, {@code Files.newInputStream},
 * {@code Files.list}, {@code Files.move}... work on it.
 *
 * <p><b>Which cluster a URI means.</b> Each member with the files service enabled opens a file system
 * for its cluster and attaches it here; stopping the node detaches it. {@code legio://<cluster>/<tree>/<path>}
 * names the cluster; {@code legio:/<tree>/<path>} means the only cluster with a running node in this
 * JVM, and fails if there are none or several. With several nodes of one cluster in the JVM, any running
 * one serves: they see the same files.
 *
 * <p>The JDK creates one instance of this class per JVM (it is listed in {@code META-INF/services} and
 * in {@code module-info}), and {@code Path.of(URI)} gives it nothing but the URI: the attached file
 * systems are therefore state of that instance. It holds them weakly: a {@code LegioNode} the application
 * no longer references is forgotten, it does not stay reachable through the JDK. If the JDK cannot load it (Legio loaded by a child class
 * loader, as in some application servers), nodes attach to a private instance instead: {@code Path.of(URI)}
 * then does not know the scheme, but {@code LegioFiles.on(legio, "docs").path("a.pdf")} still works.
 *
 * <p>Semantics: a file written through {@code newOutputStream} or {@code newByteChannel} appears, or
 * replaces the previous one, when the stream closes, never in part; {@code APPEND} and writing at
 * positions other than the end are not supported. A move inside one tree, of a file or of a whole
 * directory, is atomic ({@code ATOMIC_MOVE} accepted) and moves no data; between trees it copies then
 * deletes a file or an empty directory, refuses a non-empty directory with a
 * {@code DirectoryNotEmptyException} before writing anything, and refuses {@code ATOMIC_MOVE}. Only the {@code basic} attribute view exists; {@code lastAccessTime} is the
 * modification time.
 */
public final class LegioFileSystemProvider extends FileSystemProvider {

    public static final String SCHEME = "legio";

    /** File systems by cluster name, in attach order. Weak: each {@code LegioNode} holds its own. */
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<WeakReference<LegioFileSystem>>> attached =
            new ConcurrentHashMap<>();

    /** Called by the JDK's service loader; nodes use {@link #installed()}. */
    public LegioFileSystemProvider() {}

    /** The instance the JDK installed for {@code legio:}, or a private one if the JDK did not load it. */
    public static LegioFileSystemProvider installed() {
        for (FileSystemProvider p : FileSystemProvider.installedProviders()) {
            if (p instanceof LegioFileSystemProvider legio) {
                return legio;
            }
        }
        return new LegioFileSystemProvider();
    }

    /**
     * Opens the file system of a node and attaches it to its cluster's URIs.
     *
     * @param nodeRunning tells whether the node still runs: once it does not, the file system is closed
     */
    public LegioFileSystem attach(String clusterName, FileTrees trees, BooleanSupplier nodeRunning) {
        LegioFileSystem fs = new LegioFileSystem(this, clusterName, trees, nodeRunning);
        attached.keySet().forEach(this::firstOpen); // forgets stopped and collected nodes
        attached.computeIfAbsent(clusterName, c -> new CopyOnWriteArrayList<>()).add(new WeakReference<>(fs));
        return fs;
    }

    void detach(LegioFileSystem fs) {
        attached.computeIfPresent(fs.clusterName(), (c, list) -> {
            list.removeIf(ref -> ref.get() == null || ref.get() == fs);
            return list.isEmpty() ? null : list;
        });
    }

    @Override
    public String getScheme() {
        return SCHEME;
    }

    /** Always fails: a file system opens with its node ({@code LegioNode.start}). */
    @Override
    public LegioFileSystem newFileSystem(URI uri, Map<String, ?> env) {
        try {
            getFileSystem(uri);
        } catch (FileSystemNotFoundException none) {
            throw new UnsupportedOperationException(
                    "A Legio file system opens with its node: start one with service(LegioFiles.SERVICE)");
        }
        throw new FileSystemAlreadyExistsException(uri.toString());
    }

    @Override
    public LegioFileSystem getFileSystem(URI uri) {
        checkScheme(uri);
        String cluster = uri.getAuthority();
        if (cluster == null) {
            List<String> running = attached.keySet().stream()
                    .filter(c -> firstOpen(c) != null)
                    .sorted()
                    .toList();
            if (running.size() != 1) {
                throw new FileSystemNotFoundException(
                        running.isEmpty()
                                ? "No member with service(LegioFiles.SERVICE) is running in this JVM"
                                : "Several Legio clusters run in this JVM " + running
                                        + ": name one, legio://<cluster>/<tree>/<path>");
            }
            cluster = running.get(0);
        }
        LegioFileSystem fs = firstOpen(cluster);
        if (fs == null) {
            throw new FileSystemNotFoundException(
                    "No node of the Legio cluster " + cluster + " is running in this JVM");
        }
        return fs;
    }

    /** The first open file system of {@code cluster}; forgets the closed and collected ones before it. */
    private LegioFileSystem firstOpen(String cluster) {
        List<WeakReference<LegioFileSystem>> list = attached.get(cluster);
        if (list == null) {
            return null;
        }
        for (WeakReference<LegioFileSystem> ref : list) {
            LegioFileSystem fs = ref.get();
            if (fs != null && fs.isOpen()) {
                return fs;
            }
            if (fs != null) {
                fs.close(); // its node stopped: forget it
            } else {
                list.remove(ref);
            }
        }
        attached.computeIfPresent(cluster, (c, l) -> l.isEmpty() ? null : l);
        return null;
    }

    @Override
    public LegioPath getPath(URI uri) {
        String path = uri.getPath();
        if (path == null || !path.startsWith("/")) {
            throw new IllegalArgumentException(
                    "Expected legio:/<tree>/<path> or legio://<cluster>/<tree>/<path>: " + uri);
        }
        return getFileSystem(uri).getPath(path);
    }

    private static void checkScheme(URI uri) {
        if (!SCHEME.equalsIgnoreCase(uri.getScheme())) {
            throw new IllegalArgumentException("Not a legio: URI: " + uri);
        }
    }

    // --- content ------------------------------------------------------------------------------

    @Override
    public InputStream newInputStream(Path path, OpenOption... options) throws IOException {
        for (OpenOption o : options) {
            if (o == StandardOpenOption.APPEND || o == StandardOpenOption.WRITE) {
                throw new UnsupportedOperationException("'" + o + "' not allowed");
            }
        }
        return Channels.newInputStream(openRead(LegioPath.of(path)));
    }

    @Override
    public OutputStream newOutputStream(Path path, OpenOption... options) throws IOException {
        Set<OpenOption> opts = options.length == 0
                ? Set.of(StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)
                : Set.of(options);
        if (opts.contains(StandardOpenOption.READ)) {
            throw new IllegalArgumentException("READ not allowed");
        }
        return Channels.newOutputStream(openWrite(LegioPath.of(path), opts));
    }

    @Override
    public SeekableByteChannel newByteChannel(Path path, Set<? extends OpenOption> options, FileAttribute<?>... attrs)
            throws IOException {
        LegioPath p = LegioPath.of(path);
        if (options.contains(StandardOpenOption.WRITE) || options.contains(StandardOpenOption.APPEND)) {
            if (options.contains(StandardOpenOption.READ)) {
                throw new UnsupportedOperationException("A Legio file is open for reading or for writing, not both");
            }
            return openWrite(p, options);
        }
        return openRead(p);
    }

    private BlockReader openRead(LegioPath path) throws IOException {
        LegioPath at = path.location();
        if (at.treeName() == null) {
            throw new FileSystemException(at.toString(), null, "is a directory");
        }
        return path.getFileSystem().tree(at).openRead(at.treeKey());
    }

    private BlockWriter openWrite(LegioPath path, Set<? extends OpenOption> options) throws IOException {
        for (OpenOption o : options) {
            if (o == StandardOpenOption.APPEND) {
                throw new UnsupportedOperationException("APPEND is not supported: a Legio file is written whole");
            }
            if (o == StandardOpenOption.DELETE_ON_CLOSE) {
                throw new UnsupportedOperationException("DELETE_ON_CLOSE is not supported");
            }
        }
        LegioPath at = path.location();
        if (at.treeName() == null || at.treeKey().isEmpty()) {
            throw new FileSystemException(at.toString(), null, "is a directory");
        }
        boolean createNew = options.contains(StandardOpenOption.CREATE_NEW);
        boolean create = createNew || options.contains(StandardOpenOption.CREATE);
        return path.getFileSystem().tree(at).openWrite(at.treeKey(), createNew, create);
    }

    // --- tree ---------------------------------------------------------------------------------

    @Override
    public DirectoryStream<Path> newDirectoryStream(Path dir, DirectoryStream.Filter<? super Path> filter)
            throws IOException {
        LegioPath d = LegioPath.of(dir);
        LegioPath at = d.location();
        LegioFileSystem fs = d.getFileSystem();
        fs.ensureOpen();
        List<String> names;
        if (at.treeName() == null) {
            try {
                names = fs.trees().names();
            } catch (RuntimeException e) {
                throw new IOException("Could not list the file trees: " + e.getMessage(), e);
            }
        } else {
            names = fs.tree(at).list(at.treeKey());
        }
        List<Path> entries = new ArrayList<>();
        for (String name : names) {
            Path child = d.resolve(name);
            if (filter == null || filter.accept(child)) {
                entries.add(child);
            }
        }
        return new DirectoryStream<>() {
            private boolean iterated;

            @Override
            public Iterator<Path> iterator() {
                if (iterated) {
                    throw new IllegalStateException("Already iterated");
                }
                iterated = true;
                Iterator<Path> it = entries.iterator();
                return new Iterator<>() {
                    @Override
                    public boolean hasNext() {
                        return it.hasNext();
                    }

                    @Override
                    public Path next() {
                        if (!it.hasNext()) {
                            throw new NoSuchElementException();
                        }
                        return it.next();
                    }
                };
            }

            @Override
            public void close() {}
        };
    }

    @Override
    public void createDirectory(Path dir, FileAttribute<?>... attrs) throws IOException {
        LegioPath at = LegioPath.of(dir).location();
        if (at.treeName() == null || at.treeKey().isEmpty()) {
            throw new FileAlreadyExistsException(at.toString());
        }
        LegioPath.of(dir).getFileSystem().tree(at).createDirectory(at.treeKey());
    }

    @Override
    public void delete(Path path) throws IOException {
        LegioPath at = LegioPath.of(path).location();
        if (at.treeName() == null || at.treeKey().isEmpty()) {
            throw new FileSystemException(at.toString(), null, "the root of a file tree cannot be deleted");
        }
        if (!LegioPath.of(path).getFileSystem().tree(at).delete(at.treeKey())) {
            throw new NoSuchFileException(at.toString());
        }
    }

    @Override
    public void copy(Path source, Path target, CopyOption... options) throws IOException {
        LegioPath from = LegioPath.of(source).location();
        LegioPath to = LegioPath.of(target).location();
        List<CopyOption> opts = Arrays.asList(options);
        boolean replace = opts.contains(StandardCopyOption.REPLACE_EXISTING);
        if (from.equals(to)) {
            checkAccess(from);
            return;
        }
        BasicFileAttributes attributes = readAttributes(from, BasicFileAttributes.class);
        if (!replace && exists(to)) {
            throw new FileAlreadyExistsException(to.toString());
        }
        if (attributes.isDirectory()) {
            if (replace && exists(to)) {
                delete(to);
            }
            createDirectory(to);
        } else {
            if (to.treeName() == null || to.treeKey().isEmpty()) {
                throw new FileAlreadyExistsException(to.toString());
            }
            FileTree targetTree = to.getFileSystem().tree(to);
            if (replace
                    && exists(to)
                    && readAttributes(to, BasicFileAttributes.class).isDirectory()) {
                delete(to); // a file replaces an empty directory, as with the default file system
            }
            try (InputStream in = newInputStream(from)) {
                targetTree.write(to.treeKey(), in, !replace);
            }
        }
        if (opts.contains(StandardCopyOption.COPY_ATTRIBUTES)) {
            getFileAttributeView(to, BasicFileAttributeView.class)
                    .setTimes(attributes.lastModifiedTime(), null, attributes.creationTime());
        }
    }

    @Override
    public void move(Path source, Path target, CopyOption... options) throws IOException {
        LegioPath from = LegioPath.of(source).location();
        LegioPath to = LegioPath.of(target).location();
        List<CopyOption> opts = Arrays.asList(options);
        boolean replace = opts.contains(StandardCopyOption.REPLACE_EXISTING);
        if (from.treeName() != null
                && from.getFileSystem() == to.getFileSystem()
                && from.treeName().equals(to.treeName())) {
            from.getFileSystem().tree(from).move(from.treeKey(), to.treeKey(), replace);
            return;
        }
        if (opts.contains(StandardCopyOption.ATOMIC_MOVE)) {
            throw new AtomicMoveNotSupportedException(
                    from.toString(), to.toString(), "only a move inside one file tree is atomic");
        }
        // Across trees a move is a copy then a delete, which only an empty directory survives: refuse
        // a non-empty one before anything is written, as the default file system does across stores.
        if (from.treeName() != null
                && readAttributes(from, BasicFileAttributes.class).isDirectory()
                && !from.getFileSystem().tree(from).list(from.treeKey()).isEmpty()) {
            throw new DirectoryNotEmptyException(from.toString());
        }
        copy(
                from,
                to,
                replace
                        ? new CopyOption[] {StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES}
                        : new CopyOption[] {StandardCopyOption.COPY_ATTRIBUTES});
        delete(from);
    }

    @Override
    public boolean isSameFile(Path path, Path path2) throws IOException {
        if (!(path2 instanceof LegioPath)) {
            return false;
        }
        LegioPath a = LegioPath.of(path).location();
        LegioPath b = LegioPath.of(path2).location();
        if (a.equals(b)) {
            return true;
        }
        if (!a.getFileSystem().clusterName().equals(b.getFileSystem().clusterName()) || !exists(a) || !exists(b)) {
            return false;
        }
        Object key = readAttributes(a, BasicFileAttributes.class).fileKey();
        return key != null
                && key.equals(readAttributes(b, BasicFileAttributes.class).fileKey());
    }

    @Override
    public boolean isHidden(Path path) {
        return false;
    }

    /** Unsupported: blocks live in the cluster's memory, not in a file store. */
    @Override
    public FileStore getFileStore(Path path) {
        throw new UnsupportedOperationException("Legio files have no FileStore");
    }

    @Override
    public void checkAccess(Path path, AccessMode... modes) throws IOException {
        readAttributes(path, BasicFileAttributes.class);
        for (AccessMode m : modes) {
            if (m == AccessMode.EXECUTE) {
                throw new AccessDeniedException(path.toString(), null, "Legio files cannot be executed");
            }
        }
    }

    private boolean exists(LegioPath path) throws IOException {
        try {
            readAttributes(path, BasicFileAttributes.class);
            return true;
        } catch (NoSuchFileException | NotDirectoryException e) {
            return false;
        }
    }

    // --- attributes ---------------------------------------------------------------------------

    @Override
    @SuppressWarnings("unchecked")
    public <V extends FileAttributeView> V getFileAttributeView(Path path, Class<V> type, LinkOption... options) {
        if (type != BasicFileAttributeView.class) {
            return null;
        }
        LegioPath at = LegioPath.of(path).location();
        return (V) new BasicFileAttributeView() {
            @Override
            public String name() {
                return "basic";
            }

            @Override
            public BasicFileAttributes readAttributes() throws IOException {
                return LegioFileSystemProvider.this.readAttributes(at, BasicFileAttributes.class);
            }

            /** Sets creation and modification times; the access time is not kept. */
            @Override
            public void setTimes(FileTime lastModifiedTime, FileTime lastAccessTime, FileTime createTime)
                    throws IOException {
                if (at.treeName() == null) {
                    return;
                }
                at.getFileSystem()
                        .tree(at)
                        .setTimes(
                                at.treeKey(),
                                createTime == null ? null : createTime.toMillis(),
                                lastModifiedTime == null ? null : lastModifiedTime.toMillis());
            }
        };
    }

    @Override
    @SuppressWarnings("unchecked")
    public <A extends BasicFileAttributes> A readAttributes(Path path, Class<A> type, LinkOption... options)
            throws IOException {
        if (type != BasicFileAttributes.class) {
            throw new UnsupportedOperationException("Only BasicFileAttributes: " + type.getName());
        }
        LegioPath at = LegioPath.of(path).location();
        at.getFileSystem().ensureOpen();
        if (at.treeName() == null) {
            return (A) FileEntry.directory(0);
        }
        return (A) at.getFileSystem().tree(at).attributes(at.treeKey());
    }

    @Override
    public Map<String, Object> readAttributes(Path path, String attributes, LinkOption... options) throws IOException {
        String names = attributes;
        int colon = attributes.indexOf(':');
        if (colon >= 0) {
            if (!attributes.substring(0, colon).equals("basic")) {
                throw new UnsupportedOperationException("Only the basic view: " + attributes);
            }
            names = attributes.substring(colon + 1);
        }
        BasicFileAttributes a = readAttributes(path, BasicFileAttributes.class);
        Map<String, Object> all = new LinkedHashMap<>();
        all.put("lastModifiedTime", a.lastModifiedTime());
        all.put("lastAccessTime", a.lastAccessTime());
        all.put("creationTime", a.creationTime());
        all.put("size", a.size());
        all.put("isRegularFile", a.isRegularFile());
        all.put("isDirectory", a.isDirectory());
        all.put("isSymbolicLink", a.isSymbolicLink());
        all.put("isOther", a.isOther());
        all.put("fileKey", a.fileKey());
        if (names.equals("*")) {
            return all;
        }
        Map<String, Object> picked = new LinkedHashMap<>();
        for (String n : names.split(",")) {
            if (!all.containsKey(n)) {
                throw new IllegalArgumentException("Unknown attribute " + n);
            }
            picked.put(n, all.get(n));
        }
        return picked;
    }

    @Override
    public void setAttribute(Path path, String attribute, Object value, LinkOption... options) throws IOException {
        String name = attribute.startsWith("basic:") ? attribute.substring("basic:".length()) : attribute;
        BasicFileAttributeView view = getFileAttributeView(path, BasicFileAttributeView.class);
        switch (name) {
            case "lastModifiedTime" -> view.setTimes((FileTime) value, null, null);
            case "creationTime" -> view.setTimes(null, null, (FileTime) value);
            case "lastAccessTime" -> {} // not kept
            default -> throw new UnsupportedOperationException("Cannot set " + attribute);
        }
    }
}
