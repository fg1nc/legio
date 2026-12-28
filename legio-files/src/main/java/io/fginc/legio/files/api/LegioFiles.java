package io.fginc.legio.files.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.files.api.FileEngine.Tree;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystem;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.List;

/**
 * A tree of files and directories shared by the cluster. Add {@code legio-files} to the
 * members using this API and select {@code service(LegioFiles.SERVICE)} on their builders.
 *
 * <pre>{@code
 * LegioFiles docs = LegioFiles.on(legio, "docs");
 * docs.createDirectories("reports/2026");
 * try (OutputStream out = docs.newOutputStream("reports/2026/q4.pdf")) {
 *     source.transferTo(out);                   // published when the stream closes
 * }
 * try (InputStream in = docs.newInputStream("reports/2026/q4.pdf")) { ... }
 * Files.copy(docs.path("reports/2026/q4.pdf"), Path.of("/tmp/q4.pdf"));
 * }</pre>
 *
 * <p>Paths are relative to the tree's root: segments separated by {@code /}, a leading {@code /}
 * is ignored, {@code ""} is the root. A file's parent directory must exist.
 *
 * <p><b>Storage.</b> Each file and directory is a node with an id: its metadata (size, dates) is one
 * map entry under that id, and each directory keeps the names of its children in one map entry, its
 * index. The bytes are cut into blocks of 4 MiB, each a map entry spread and replicated like any
 * other ({@code backupCount} copies). Streams hold at most one block in memory, whatever the file
 * size. Resolving a path reads one directory index per level; listing a directory reads its index
 * only, whatever the size of the tree.
 *
 * <p><b>Atomic writes.</b> A file written through {@link #newOutputStream} appears, or replaces its
 * previous content, when the stream closes, all at once. Two writers of the same file both succeed:
 * the last to close wins. A reader keeps reading the content it opened even if the file is replaced
 * or deleted meanwhile, so it sees the old content or the new one, never a mix; a reader idle for
 * more than two minutes may lose it and fail. A {@link #move} is atomic too, even of a directory
 * with everything below it: readers find it at its old path until one instant, at its new path
 * after it.
 *
 * <p>Failures to reach the cluster are {@link IOException}s, like the file errors
 * ({@link NoSuchFileException}, {@link FileAlreadyExistsException}, {@link DirectoryNotEmptyException}...).
 * Thread-safe; streams are not.
 */
public final class LegioFiles implements io.fginc.legio.operations.FileAccess.Files {
    private static LocalFiles local(LegioNode member) {
        return member.service(LocalFiles.class)
                .orElseThrow(() -> new io.fginc.legio.api.LegioException(
                        "Files unavailable on this member. Add legio-files and enable service(LegioFiles.SERVICE)"));
    }

    /// Opens a tree on a member running the Files service.
    public static LegioFiles on(LegioNode member, String tree) {
        return local(member).files(tree);
    }

    /// Lists the names of all available shared trees.
    public static List<String> trees(LegioNode member) throws IOException {
        return local(member).fileTrees();
    }

    /// Returns this member's NIO view of all shared trees.
    public static FileSystem fileSystem(LegioNode member) {
        return local(member).engine.fileSystem();
    }

    /// Enable the file engine and the legio: NIO scheme on this member. Requires legio-files.
    public static final Capability SERVICE = new Capability("files", 1);

    @Override
    public List<io.fginc.legio.operations.FileAccess.Item> directory(String path) throws IOException {
        var items = new java.util.ArrayList<io.fginc.legio.operations.FileAccess.Item>();
        for (String name : list(path)) {
            try {
                items.add(new io.fginc.legio.operations.FileAccess.Item(
                        name, stat(path.isEmpty() ? name : path + "/" + name)));
            } catch (NoSuchFileException removed) {
                /* removed after listing */
            }
        }
        return List.copyOf(items);
    }

    @Override
    public io.fginc.legio.operations.FileAccess.FileInfo stat(String path) throws IOException {
        var a = attributes(path);
        return new io.fginc.legio.operations.FileAccess.FileInfo(
                a.isDirectory(), a.size(), a.lastModifiedTime().toInstant());
    }

    @Override
    public io.fginc.legio.operations.FileAccess.Preview preview(String path) throws IOException {
        try (var in = newInputStream(path)) {
            return new io.fginc.legio.operations.FileAccess.Preview(
                    new String(in.readNBytes(65536), java.nio.charset.StandardCharsets.UTF_8), in.read() != -1);
        }
    }

    @Override
    public long upload(String path, Path local) throws IOException {
        try (var in = java.nio.file.Files.newInputStream(local)) {
            return upload(path, in);
        }
    }

    public long upload(String path, InputStream in) throws IOException {
        int slash = path.lastIndexOf('/');
        if (slash > 0) createDirectories(path.substring(0, slash));
        return write(path, in);
    }

    @Override
    public long download(String path, Path local) throws IOException {
        try (var channel = newReadChannel(path)) {
            return io.fginc.legio.operations.Downloads.copy(Channels.newInputStream(channel), local, channel.size());
        }
    }

    private final Tree tree;
    private final FileSystem fileSystem;

    LegioFiles(Tree tree, FileSystem fileSystem) {
        this.tree = tree;
        this.fileSystem = fileSystem;
    }

    /// {@return the shared file tree's name, the first path segment below the file system root}
    public String name() {
        return tree.name();
    }

    /// The file at `path` as a [java.nio.file.Path] of the `legio:` file system, for
    /// [java.nio.file.Files]. Its URI is `legio://<cluster>/<tree>/<path>`.
    ///
    /// @param path location within this shared tree
    /// @return a Java NIO path bound to this tree
    public Path path(String path) {
        return fileSystem.getPath("/" + tree.name(), tree.normalized(path));
    }

    /// Opens the file for reading, at most one block in memory at a time.
    ///
    /// @param path location within this shared tree
    /// @return a stream for reading file bytes, to be closed by the caller
    /// @throws NoSuchFileException if there is no file at `path`
    /// @throws IOException if the file tree operation fails
    public InputStream newInputStream(String path) throws IOException {
        return Channels.newInputStream(newReadChannel(path));
    }

    /// Opens a read-only channel whose size and bytes belong to the same version even if the file is
    /// replaced. Close it to release the blocks. Like [#newInputStream], this does not require the node's
    /// NIO file system to be open.
    ///
    /// @param path location within this shared tree
    /// @return a seekable channel for random access, to be closed by the caller
    /// @throws NoSuchFileException if there is no file at `path`
    /// @throws IOException if the file tree operation fails
    public SeekableByteChannel newReadChannel(String path) throws IOException {
        return tree.openRead(path);
    }

    /// Opens the file for writing, creating it or replacing its content. Nothing is visible until
    /// `close()`, which publishes everything written. To publish nothing when the source fails, use
    /// [#write(String, InputStream)].
    ///
    /// @param path location within this shared tree
    /// @return a stream to close after writing the new file contents
    /// @throws IOException if the file tree operation fails
    public OutputStream newOutputStream(String path) throws IOException {
        return Channels.newOutputStream(tree.openWrite(path, false, true));
    }

    /// Writes the file from `content` (read to its end, not closed), creating it or replacing its content,
    /// all or nothing: if reading `content` fails, the file is left as it was.
    ///
    /// @param path location within this shared tree
    /// @param content bytes to write as the file contents
    /// @return the file size
    /// @throws IOException if the file tree operation fails
    public long write(String path, InputStream content) throws IOException {
        return tree.write(path, content, false);
    }

    /// True if a file or directory is at `path`.
    ///
    /// @param path location within this shared tree
    /// @return whether the path exists in this tree
    /// @throws IOException if the file tree operation fails
    public boolean exists(String path) throws IOException {
        return tree.exists(path);
    }

    /// Size, creation and modification times, and kind of the file or directory at `path`.
    ///
    /// @param path location within this shared tree
    /// @return the file or directory metadata
    /// @throws IOException if the file tree operation fails
    public BasicFileAttributes attributes(String path) throws IOException {
        return tree.attributes(path);
    }

    /// Size in bytes of the file at `path`.
    ///
    /// @param path location within this shared tree
    /// @return the file length in bytes
    /// @throws IOException if the file tree operation fails
    public long size(String path) throws IOException {
        return tree.attributes(path).size();
    }

    /// Deletes the file, or the empty directory, at `path`. Its blocks are removed once no reader uses
    /// them.
    ///
    /// @param path location within this shared tree
    /// @throws NoSuchFileException if nothing is there
    /// @throws IOException if the file tree operation fails
    public void delete(String path) throws IOException {
        if (!tree.delete(path)) {
            throw new NoSuchFileException("/" + tree.normalized(path));
        }
    }

    /// Deletes the file or empty directory if present; false if nothing was there.
    ///
    /// @param path location within this shared tree
    /// @return whether an existing entry was deleted
    /// @throws IOException if the file tree operation fails
    public boolean deleteIfExists(String path) throws IOException {
        return tree.delete(path);
    }

    /// Moves or renames a file or a directory with everything inside, atomically, keeping contents and
    /// dates: no block is copied and nothing below a directory is rewritten, so a directory of a million
    /// files moves as fast as an empty one. Fails if `target` exists, or is inside `source`.
    ///
    /// @param source path to move within this tree
    /// @param target destination path within the same tree
    /// @throws IOException if the file tree operation fails
    public void move(String source, String target) throws IOException {
        tree.move(source, target, false);
    }

    /// Like [#move(String, String)], replacing a file or empty directory at `target`.
    ///
    /// @param source path to move within this tree
    /// @param target destination path within the same tree
    /// @throws IOException if the file tree operation fails
    public void moveReplacing(String source, String target) throws IOException {
        tree.move(source, target, true);
    }

    /// Names of the files and directories directly inside `directory`, sorted. Reads the directory's index
    /// alone: the cost grows with the directory, not with the tree.
    ///
    /// @param directory directory whose immediate children to list
    /// @return the entries immediately below the directory
    /// @throws IOException if the file tree operation fails
    public List<String> list(String directory) throws IOException {
        return tree.list(directory);
    }

    /// Creates an empty directory; its parent must exist.
    ///
    /// @param path location within this shared tree
    /// @throws IOException if the file tree operation fails
    public void createDirectory(String path) throws IOException {
        tree.createDirectory(path);
    }

    /// Creates the directory and its missing parents; nothing if it already exists.
    ///
    /// @param path location within this shared tree
    /// @throws IOException if the file tree operation fails
    public void createDirectories(String path) throws IOException {
        tree.createDirectories(path);
    }

    /// Repairs what crashes left behind: finishes or undoes a move whose node died, reopens a directory a
    /// dying delete had closed to new files, removes files and directories no name leads to any more, and
    /// the blocks of writes whose node died, of contents nothing points to, of contents whose last reader
    /// died. Normal deletes and replacements free their blocks at once and need no sweep. Run it now and
    /// then, for example hourly, from any node.
    ///
    /// @return the number of contents removed
    /// @throws IOException if the file tree operation fails
    public int sweep() throws IOException {
        return tree.sweep();
    }

    /// Like [#sweep()], removing unfinished writes silent for `staleAfter` (default 10 minutes).
    /// `staleAfter` must exceed the longest pause of a writer between two blocks plus the clock difference
    /// between nodes.
    ///
    /// @param staleAfter minimum age before abandoned writes may be reclaimed
    /// @return the number of unreferenced contents removed
    /// @throws IOException if the file tree operation fails
    public int sweep(Duration staleAfter) throws IOException {
        return tree.sweep(staleAfter);
    }

    /// {@return how the tree's blocks are stored over the whole cluster: block positions of its files,
    /// distinct blocks stored, blocks shared by several contents, deletions pending} Reads every block
    /// reference of the tree from every member, like a {@link #sweep()}: call it for a report, not on
    /// every request. What each member holds on its disk is in {@link LegioNode#clusterInfo()} ({@link
    /// MemberInfo.Storage#blocks()}).
    ///
    /// @throws IOException if the file tree operation fails
    public FileTreeStats stats() throws IOException {
        return tree.stats();
    }

    @Override
    public String toString() {
        return "LegioFiles[" + tree.name() + "]";
    }
}
