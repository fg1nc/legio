package io.fginc.legio.dataset.testing;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AccessMode;
import java.nio.file.CopyOption;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.FileSystem;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.StandardOpenOption;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileAttributeView;
import java.nio.file.attribute.UserPrincipalLookupService;
import java.nio.file.spi.FileSystemProvider;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.StreamSupport;

/**
 * Files of any file system whose operations {@link Interruptions} can cut: give the sink under test the location
 * {@link #location}, a URI of this provider ({@code interrupted:}), in place of the directory's path.
 *
 * <p>Creating a file, closing one that was written, creating a directory, deleting and renaming are
 * one effect each. A stop leaves a file being written as it is, incomplete.
 */
public final class InterruptedFiles extends FileSystemProvider {

    private static final String SCHEME = "interrupted";
    /** By the path of its URI, a number: the directory of each location, with its interruptions. */
    private static final Map<String, Name> KNOWN = new ConcurrentHashMap<>();

    private static final AtomicInteger NEXT = new AtomicInteger();

    /** All instances behave alike: the JDK makes its own. */
    private static final InterruptedFiles PROVIDER = new InterruptedFiles();

    /// For discovery by [java.util.ServiceLoader].
    public InterruptedFiles() {}

    /// The directory `directory`, its operations cut by `interruptions`.
    ///
    /// @param directory a directory, which may not exist yet
    /// @param interruptions decides which effect fails
    /// @return a URI that `Path.of(URI)` opens
    public static String location(Path directory, Interruptions interruptions) {
        String path = "/" + NEXT.incrementAndGet();
        KNOWN.put(path, new Name(new Files(interruptions, directory.getFileSystem()), directory));
        return SCHEME + ":" + path;
    }

    @Override
    public String getScheme() {
        return SCHEME;
    }

    @Override
    public Path getPath(URI uri) {
        Name directory = KNOWN.get(uri.getPath());
        if (directory == null) {
            throw new IllegalArgumentException("Not a location of InterruptedFiles: " + uri);
        }
        return directory;
    }

    @Override
    public FileSystem newFileSystem(URI uri, Map<String, ?> env) {
        throw new UnsupportedOperationException();
    }

    @Override
    public FileSystem getFileSystem(URI uri) {
        return getPath(uri).getFileSystem();
    }

    private static Path real(Path path) {
        Name name = (Name) path;
        name.files.interruptions.access();
        return name.real;
    }

    private static void effect(Path path) throws IOException {
        ((Name) path).files.interruptions.effect(IOException::new);
    }

    @Override
    public SeekableByteChannel newByteChannel(
            Path path, Set<? extends OpenOption> options, FileAttribute<?>... attributes) throws IOException {
        Path real = real(path);
        SeekableByteChannel channel = java.nio.file.Files.newByteChannel(real, options, attributes);
        if (!options.contains(StandardOpenOption.WRITE)) {
            return channel;
        }
        try {
            effect(path);
        } catch (IOException | Interruptions.Stopped e) {
            channel.close();
            throw e;
        }
        return new Written(channel, path);
    }

    @Override
    public DirectoryStream<Path> newDirectoryStream(Path directory, DirectoryStream.Filter<? super Path> filter)
            throws IOException {
        Files files = ((Name) directory).files;
        DirectoryStream<Path> stream =
                java.nio.file.Files.newDirectoryStream(real(directory), p -> filter.accept(files.wrap(p)));
        return new DirectoryStream<>() {
            @Override
            public Iterator<Path> iterator() {
                return StreamSupport.stream(stream.spliterator(), false)
                        .map(files::wrap)
                        .iterator();
            }

            @Override
            public void close() throws IOException {
                stream.close();
            }
        };
    }

    @Override
    public void createDirectory(Path directory, FileAttribute<?>... attributes) throws IOException {
        java.nio.file.Files.createDirectory(real(directory), attributes);
        effect(directory);
    }

    @Override
    public void delete(Path path) throws IOException {
        java.nio.file.Files.delete(real(path));
        effect(path);
    }

    @Override
    public void copy(Path source, Path target, CopyOption... options) throws IOException {
        java.nio.file.Files.copy(real(source), real(target), options);
        effect(target);
    }

    @Override
    public void move(Path source, Path target, CopyOption... options) throws IOException {
        java.nio.file.Files.move(real(source), real(target), options);
        effect(target);
    }

    @Override
    public boolean isSameFile(Path path, Path other) throws IOException {
        return other instanceof Name && java.nio.file.Files.isSameFile(real(path), real(other));
    }

    @Override
    public boolean isHidden(Path path) throws IOException {
        return java.nio.file.Files.isHidden(real(path));
    }

    @Override
    public FileStore getFileStore(Path path) throws IOException {
        return java.nio.file.Files.getFileStore(real(path));
    }

    @Override
    public void checkAccess(Path path, AccessMode... modes) throws IOException {
        Path real = real(path);
        real.getFileSystem().provider().checkAccess(real, modes);
    }

    @Override
    public <V extends FileAttributeView> V getFileAttributeView(Path path, Class<V> type, LinkOption... options) {
        return java.nio.file.Files.getFileAttributeView(real(path), type, options);
    }

    @Override
    public <A extends BasicFileAttributes> A readAttributes(Path path, Class<A> type, LinkOption... options)
            throws IOException {
        return java.nio.file.Files.readAttributes(real(path), type, options);
    }

    @Override
    public Map<String, Object> readAttributes(Path path, String attributes, LinkOption... options) throws IOException {
        return java.nio.file.Files.readAttributes(real(path), attributes, options);
    }

    @Override
    public void setAttribute(Path path, String attribute, Object value, LinkOption... options) throws IOException {
        java.nio.file.Files.setAttribute(real(path), attribute, value, options);
    }

    /** A file being written; closing it is an effect, writing to it is not. */
    private record Written(SeekableByteChannel channel, Path path) implements SeekableByteChannel {

        @Override
        public int read(ByteBuffer target) throws IOException {
            return channel.read(target);
        }

        @Override
        public int write(ByteBuffer source) throws IOException {
            real(path);
            return channel.write(source);
        }

        @Override
        public long position() throws IOException {
            return channel.position();
        }

        @Override
        public SeekableByteChannel position(long position) throws IOException {
            channel.position(position);
            return this;
        }

        @Override
        public long size() throws IOException {
            return channel.size();
        }

        @Override
        public SeekableByteChannel truncate(long size) throws IOException {
            channel.truncate(size);
            return this;
        }

        @Override
        public boolean isOpen() {
            return channel.isOpen();
        }

        @Override
        public void close() throws IOException {
            if (channel.isOpen()) {
                channel.close();
                effect(path);
            }
        }
    }

    /** A file system, seen through the interruptions of one location. */
    private static final class Files extends FileSystem {

        private final Interruptions interruptions;
        private final FileSystem real;

        Files(Interruptions interruptions, FileSystem real) {
            this.interruptions = interruptions;
            this.real = real;
        }

        Path wrap(Path path) {
            return path == null ? null : new Name(this, path);
        }

        @Override
        public FileSystemProvider provider() {
            return PROVIDER;
        }

        @Override
        public void close() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isOpen() {
            return true;
        }

        @Override
        public boolean isReadOnly() {
            return false;
        }

        @Override
        public String getSeparator() {
            return real.getSeparator();
        }

        @Override
        public Iterable<Path> getRootDirectories() {
            return () -> StreamSupport.stream(real.getRootDirectories().spliterator(), false)
                    .map(this::wrap)
                    .iterator();
        }

        @Override
        public Iterable<FileStore> getFileStores() {
            return real.getFileStores();
        }

        @Override
        public Set<String> supportedFileAttributeViews() {
            return real.supportedFileAttributeViews();
        }

        @Override
        public Path getPath(String first, String... more) {
            return wrap(real.getPath(first, more));
        }

        @Override
        public PathMatcher getPathMatcher(String pattern) {
            PathMatcher matcher = real.getPathMatcher(pattern);
            return path -> matcher.matches(((Name) path).real);
        }

        @Override
        public UserPrincipalLookupService getUserPrincipalLookupService() {
            return real.getUserPrincipalLookupService();
        }

        @Override
        public WatchService newWatchService() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Files files && files.interruptions == interruptions;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(interruptions);
        }
    }

    /** A path of {@link Files}. */
    private record Name(Files files, Path real) implements Path {

        private Path unwrap(Path other) {
            return other instanceof Name name ? name.real : other;
        }

        @Override
        public FileSystem getFileSystem() {
            return files;
        }

        @Override
        public boolean isAbsolute() {
            return real.isAbsolute();
        }

        @Override
        public Path getRoot() {
            return files.wrap(real.getRoot());
        }

        @Override
        public Path getFileName() {
            return files.wrap(real.getFileName());
        }

        @Override
        public Path getParent() {
            return files.wrap(real.getParent());
        }

        @Override
        public int getNameCount() {
            return real.getNameCount();
        }

        @Override
        public Path getName(int index) {
            return files.wrap(real.getName(index));
        }

        @Override
        public Path subpath(int begin, int end) {
            return files.wrap(real.subpath(begin, end));
        }

        @Override
        public boolean startsWith(Path other) {
            return other instanceof Name name && real.startsWith(name.real);
        }

        @Override
        public boolean endsWith(Path other) {
            return other instanceof Name name && real.endsWith(name.real);
        }

        @Override
        public Path normalize() {
            return files.wrap(real.normalize());
        }

        @Override
        public Path resolve(Path other) {
            return files.wrap(real.resolve(unwrap(other)));
        }

        @Override
        public Path relativize(Path other) {
            return files.wrap(real.relativize(unwrap(other)));
        }

        @Override
        public URI toUri() {
            throw new UnsupportedOperationException("only InterruptedFiles.location names a directory");
        }

        @Override
        public Path toAbsolutePath() {
            return files.wrap(real.toAbsolutePath());
        }

        @Override
        public Path toRealPath(LinkOption... options) throws IOException {
            return files.wrap(real.toRealPath(options));
        }

        @Override
        public File toFile() {
            throw new UnsupportedOperationException();
        }

        @Override
        public WatchKey register(WatchService watcher, WatchEvent.Kind<?>[] events, WatchEvent.Modifier... modifiers) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int compareTo(Path other) {
            return real.compareTo(unwrap(other));
        }

        @Override
        public String toString() {
            return real.toString();
        }
    }
}
