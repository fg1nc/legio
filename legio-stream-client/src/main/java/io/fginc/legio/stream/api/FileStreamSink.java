package io.fginc.legio.stream.api;

import io.fginc.legio.TaskContext;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Writes the elements of a stream as lines of text ({@code String.valueOf(element)}, UTF-8, ended by
 * {@code \n}) to rolling files in a directory, each element exactly once when the stream takes
 * checkpoints.
 *
 * <pre>{@code
 * totals.to(FileStreamSink.of("legio:/out/totals"));
 * }</pre>
 *
 * <p><b>Where the files are.</b> {@code location} is a directory of Legio's file system (a
 * {@code legio:} URI, see {@code LegioFiles.fileSystem(member)}) or of a disk every member sees at the same path;
 * it is created when missing.
 *
 * <p><b>Files and commits.</b> Each subtask writes to its own hidden file
 * ({@code .<prefixLength>-<prefix>-<subtask>-<id>.inprogress}), and starts a new one once a file reaches
 * {@code rollBytes}. When the stream takes a checkpoint, {@code prepare} closes the open file and
 * renames the files written since the last checkpoint to a hidden pending name; once the checkpoint
 * is complete, {@code commit} renames each to its final, visible name
 * {@code <prefix>-<subtask>-<checkpoint>-<n>-<id><suffix>}, atomically. A commit repeated after a
 * restart finds the file already renamed and does nothing. Each subtask also notes the last
 * checkpoint it committed in whole, in a hidden empty file ({@code .<prefixLength>-<prefix>-<subtask>-committed-<checkpoint>}):
 * a file of a checkpoint so noted may be gone, taken away by its reader (a drop box), and its commit
 * repeated still does nothing. Otherwise, if both files are missing, the commit fails. A checkpoint
 * that will never complete
 * deletes its pending files. Readers of the directory that skip hidden names (such as
 * {@link FileStreamSource}) thus see each element once, in whole files. Without checkpoints, files
 * are committed from time to time, and an element may be written twice after a failure.
 *
 * <p>On disk, {@code prepare} forces the file's bytes to the device before renaming; Legio files
 * are replicated once closed.
 *
 * <p><b>Restarts.</b> A subtask that starts deletes the in-progress files its previous runs left,
 * and, once the checkpoint it restarts from is committed ({@link Writer#recover}), their pending
 * files: those of checkpoints that never completed. A job cancelled or failed deletes the pending
 * files of its checkpoints not complete.
 *
 * <p><b>Pitfalls.</b> Pending files stay hidden in the directory only when a member died between
 * {@code prepare} and {@code commit} and the job never started again. Two streams writing the same
 * directory with the same prefix delete each other's files. Deleting the directory's hidden files
 * while the stream runs loses data.
 *
 * @param location  the directory: a path, or a URI such as {@code legio:/tree/dir}
 * @param prefix    the start of the file names, {@code part} by default
 * @param suffix    the end of the file names, {@code .txt} by default
 * @param rollBytes the size from which a subtask starts a new file, 128 MiB by default
 * @param <T>       type of the elements
 */
public record FileStreamSink<T>(String location, String prefix, String suffix, long rollBytes)
        implements StreamSink<T> {

    private static final System.Logger LOG = System.getLogger(FileStreamSink.class.getName());

    /// Configures the output location and the prefix and suffix used to name stream files.
    ///
    /// @param location the directory: a path, or a URI such as `legio:/tree/dir`
    /// @param prefix the start of the file names, `part` by default
    /// @param suffix the end of the file names, `.txt` by default
    /// @param rollBytes the size from which a subtask starts a new file, 128 MiB by default
    public FileStreamSink {
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(prefix, "prefix");
        Objects.requireNonNull(suffix, "suffix");
        if (prefix.isEmpty() || !FileStreamSource.visible(prefix) || prefix.contains("/")) {
            throw new IllegalArgumentException("prefix must be a visible file name: " + prefix);
        }
        if (rollBytes <= 0) {
            throw new IllegalArgumentException("rollBytes must be positive");
        }
    }

    /// Writes to directory `location`, files `part-...txt` of at most about 128 MiB.
    ///
    /// @param <T> type of incoming events to write
    /// @param location path or URI accessible to the members running the stream
    /// @return a stream destination writing files under the selected location
    public static <T> FileStreamSink<T> of(String location) {
        return new FileStreamSink<>(location, "part", ".txt", 128L << 20);
    }

    /// The same sink, its files named `<prefix>-...<suffix>`.
    ///
    /// @param prefix text preceding each generated file name
    /// @param suffix text appended to each generated file name
    /// @return a sink using the supplied naming convention
    public FileStreamSink<T> named(String prefix, String suffix) {
        return new FileStreamSink<>(location, prefix, suffix, rollBytes);
    }

    /// The same sink, starting a new file once one reaches `bytes`.
    ///
    /// @param bytes size threshold in bytes for rolling the output file
    /// @return a sink with the new rotation threshold
    public FileStreamSink<T> rollBytes(long bytes) {
        return new FileStreamSink<>(location, prefix, suffix, bytes);
    }

    @Override
    public Writer<T> open(int subtask, int parallelism, TaskContext task) throws IOException {
        Path directory = FileStreamSource.path(location);
        Files.createDirectories(directory);
        String mine = hiddenPrefix(subtask);
        try (Stream<Path> listed = Files.list(directory)) {
            for (Path p : (Iterable<Path>) listed::iterator) {
                String name = p.getFileName().toString();
                if (name.startsWith(mine) && name.endsWith(".inprogress")) {
                    Files.deleteIfExists(p);
                    LOG.log(System.Logger.Level.DEBUG, "Deleted file, left by an earlier run");
                }
            }
        }
        return new FileWriter(directory, subtask);
    }

    @Override
    public Set<Capability> requirements() {
        return FileStreamSource.requirements(location);
    }

    @Override
    public String describe() {
        return "files of '" + location + "'";
    }

    /** The length separates, for instance, subtask 0 of "sales" from any subtask of "sales-00000-east". */
    private String hiddenPrefix(int subtask) {
        return "." + prefix.length() + "-" + String.format(Locale.ROOT, "%s-%05d-", prefix, subtask);
    }

    /** The start of the hidden name that notes the last checkpoint subtask {@code subtask} committed. */
    private String committedPrefix(int subtask) {
        return hiddenPrefix(subtask) + "committed-";
    }

    /** The hidden name of a file prepared, before its commit renames it to {@code target}. */
    private String pendingName(String target) {
        return "." + prefix.length() + "-" + target + ".pending";
    }

    /** Writes the files of one subtask. */
    private final class FileWriter implements Writer<T> {
        private final Path directory;
        private final int subtask;
        private final List<String> closed = new ArrayList<>();
        private String open;
        private SeekableByteChannel channel;
        private OutputStream out;
        private long written;

        FileWriter(Path directory, int subtask) {
            this.directory = directory;
            this.subtask = subtask;
        }

        @Override
        public void write(T element) throws IOException {
            if (out == null) {
                open = hiddenPrefix(subtask) + UUID.randomUUID() + ".inprogress";
                channel = Files.newByteChannel(
                        directory.resolve(open), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                out = new BufferedOutputStream(Channels.newOutputStream(channel), 64 * 1024);
                written = 0;
            }
            byte[] line = (String.valueOf(element) + "\n").getBytes(StandardCharsets.UTF_8);
            out.write(line);
            written += line.length;
            if (written >= rollBytes) {
                closeOpen();
            }
        }

        /** Closes the open file, durably, and keeps it for the next {@code prepare}. */
        private void closeOpen() throws IOException {
            if (out == null) {
                return;
            }
            out.flush();
            if (channel instanceof FileChannel file) {
                file.force(true);
            }
            out.close();
            closed.add(open);
            out = null;
            channel = null;
            open = null;
        }

        @Override
        public byte[] prepare(long checkpoint) throws IOException {
            closeOpen();
            if (closed.isEmpty()) {
                return new byte[0];
            }
            String id = UUID.randomUUID().toString().substring(0, 8);
            List<String> targets = new ArrayList<>();
            for (String file : closed) {
                String target = String.format(
                        Locale.ROOT,
                        "%s-%05d-%012d-%03d-%s%s",
                        prefix,
                        subtask,
                        checkpoint,
                        targets.size(),
                        id,
                        suffix);
                Files.move(
                        directory.resolve(file),
                        directory.resolve(pendingName(target)),
                        StandardCopyOption.ATOMIC_MOVE);
                targets.add(target);
            }
            closed.clear();
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (var data = new DataOutputStream(bytes)) {
                data.writeInt(targets.size());
                for (String target : targets) {
                    data.writeUTF(target);
                }
            }
            return bytes.toByteArray();
        }

        @Override
        public void commit(long checkpoint, byte[] prepared) throws IOException {
            List<String> targets = targets(prepared);
            for (String target : targets) {
                Path pending = directory.resolve(pendingName(target));
                Path published = directory.resolve(target);
                try {
                    Files.move(pending, published, StandardCopyOption.ATOMIC_MOVE);
                } catch (NoSuchFileException missing) {
                    if (Files.isRegularFile(published, LinkOption.NOFOLLOW_LINKS)) {
                        LOG.log(System.Logger.Level.DEBUG, "File already committed");
                    } else if (lastCommitted() >= checkpoint) {
                        LOG.log(System.Logger.Level.DEBUG, "File already committed, and taken away since");
                    } else {
                        throw missing;
                    }
                }
            }
            if (!targets.isEmpty()) {
                noteCommitted(checkpoint);
            }
        }

        /** The last checkpoint this subtask committed in whole, as noted; -1 for none. */
        private long lastCommitted() throws IOException {
            String noted = committedPrefix(subtask);
            long last = -1;
            try (Stream<Path> listed = Files.list(directory)) {
                for (Path p : (Iterable<Path>) listed::iterator) {
                    String name = p.getFileName().toString();
                    if (name.startsWith(noted)) {
                        try {
                            last = Math.max(last, Long.parseLong(name.substring(noted.length())));
                        } catch (NumberFormatException e) {
                            // not a note of this sink
                        }
                    }
                }
            }
            return last;
        }

        /** Notes that {@code checkpoint} is committed in whole, then drops the notes before it. */
        private void noteCommitted(long checkpoint) throws IOException {
            String noted = committedPrefix(subtask);
            String name = noted + String.format(Locale.ROOT, "%012d", checkpoint);
            try {
                Files.createFile(directory.resolve(name));
            } catch (FileAlreadyExistsException e) {
                // noted by an earlier run
            }
            try (Stream<Path> listed = Files.list(directory)) {
                for (Path p : (Iterable<Path>) listed::iterator) {
                    String other = p.getFileName().toString();
                    if (other.startsWith(noted) && other.compareTo(name) < 0) {
                        Files.deleteIfExists(p);
                    }
                }
            }
        }

        @Override
        public void abort(long checkpoint, byte[] prepared) throws IOException {
            for (String target : targets(prepared)) {
                Files.deleteIfExists(directory.resolve(pendingName(target)));
            }
        }

        /** Deletes the pending files of this subtask: what the restored checkpoint kept is committed. */
        @Override
        public void recover(long checkpoint) throws IOException {
            String mine = hiddenPrefix(subtask);
            try (Stream<Path> listed = Files.list(directory)) {
                for (Path p : (Iterable<Path>) listed::iterator) {
                    String name = p.getFileName().toString();
                    if (name.startsWith(mine) && name.endsWith(".pending")) {
                        Files.deleteIfExists(p);
                        LOG.log(System.Logger.Level.DEBUG, "Deleted file, prepared for no kept checkpoint");
                    }
                }
            }
        }

        private static List<String> targets(byte[] prepared) throws IOException {
            if (prepared == null || prepared.length == 0) {
                return List.of();
            }
            List<String> targets = new ArrayList<>();
            try (var in = new BoundedInput(prepared)) {
                for (int n = in.readInt(); n > 0; n--) {
                    // A checkpoint is data: a name that leads out of the directory is refused.
                    targets.add(FileStreamSource.fileName(in.readUTF()));
                }
            }
            return targets;
        }

        @Override
        public void close() throws IOException {
            if (out != null) {
                out.close();
                out = null;
            }
        }
    }
}
