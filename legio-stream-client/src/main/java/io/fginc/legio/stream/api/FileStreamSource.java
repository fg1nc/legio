package io.fginc.legio.stream.api;

import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.channels.Channels;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Watches a directory and streams the lines of the files that appear in it, each file once, from
 * its first line to its last. Lines are UTF-8, ended by {@code \n} or {@code \r\n}; the last line
 * of a file needs no end.
 *
 * <pre>{@code
 * Streams.on(legio)
 *         .from(FileStreamSource.of("legio:/inbox/orders"), WatermarkStrategy.none())
 *         .map(Order::parse)
 * }</pre>
 *
 * <p><b>Where the files are.</b> {@code location} is a directory of Legio's file system (a
 * {@code legio:} URI, such as {@code legio:/tree/dir}, see {@code LegioFiles.fileSystem(member)}) or of a disk
 * that every member reading it sees at the same path (a path, or a {@code file:} URI). Prefer Legio
 * files: a Legio file appears whole when its writer closes it, so the source never sees one half
 * written, and every member sees the same directory.
 *
 * <p><b>Which files.</b> The regular files directly in the directory, except hidden ones: a name
 * starting with {@code .} or {@code _}. Symbolic links are not followed: a link is not read, nor
 * what it points to. Files are read oldest first (last modification time, then
 * name). <b>Pitfall:</b> on a disk, a file is read as soon as it is listed, so a writer must write it
 * under a hidden name and rename it once complete (what {@link FileStreamSink} does); a file still
 * growing would be read only up to where it was. A file is read once: changing a file already read
 * has no effect. If a successful scan finds the file missing, a new file under the same name
 * will be read again. A temporarily missing directory does not establish that any individual
 * file was deleted. A watching reader keeps its position until the directory returns.
 *
 * <p><b>Splits.</b> With {@link #splits(int) splits(n)}, the files are spread over {@code n} splits
 * by the hash of their name, so that {@code n} subtasks read them side by side; one by default.
 * Changing {@code n} gives new split ids: the stream then starts the directory over.
 *
 * <p><b>Position.</b> A split's position is the file it is reading, the byte offset of the next line,
 * and the names of the files it has finished that are still in the directory. A restarted stream
 * reads on from there, neither losing nor repeating a line. <b>Pitfall:</b> the position grows with
 * the files finished and kept: move or delete the files read, for example after a day, rather than
 * leaving millions of them in the directory.
 *
 * <p><b>Lines.</b> A line longer than {@code maxLineBytes} (1 MiB by default) fails the read with an
 * {@link IOException} instead of growing without end in memory.
 *
 * <p>The directory is listed every {@code scanInterval} (one second by default) while there is
 * nothing to read. With {@link #once()}, the source reads the files there when the stream starts and
 * ends, for a bounded stream.
 *
 * @param location     the directory: a path, or a URI such as {@code legio:/tree/dir}
 * @param splits       how many splits share the files, at least one
 * @param watch        whether the source waits for new files; {@code false} reads those there and ends
 * @param scanInterval how often the directory is listed while there is nothing to read
 * @param maxLineBytes the longest line read, in bytes, without its end
 */
public record FileStreamSource(String location, int splits, boolean watch, Duration scanInterval, int maxLineBytes)
        implements StreamSource<String, FileStreamSource.Share> {

    /** At most this many lines per poll. */
    static final int BATCH = 1024;

    /** The longest line by default: 1 MiB. */
    public static final int MAX_LINE_BYTES = 1 << 20;

    private static final System.Logger LOG = System.getLogger(FileStreamSource.class.getName());

    /// Configures file discovery at the given location with a scan interval and a positive split count.
    ///
    /// @param location the directory: a path, or a URI such as `legio:/tree/dir`
    /// @param splits how many splits share the files, at least one
    /// @param watch whether the source waits for new files; `false` reads those there and ends
    /// @param scanInterval how often the directory is listed while there is nothing to read
    /// @param maxLineBytes the longest line read, in bytes, without its end
    public FileStreamSource {
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(scanInterval, "scanInterval");
        if (splits <= 0) {
            throw new IllegalArgumentException("splits must be positive");
        }
        if (scanInterval.isNegative() || scanInterval.isZero()) {
            throw new IllegalArgumentException("scanInterval must be positive");
        }
        if (maxLineBytes <= 0) {
            throw new IllegalArgumentException("maxLineBytes must be positive");
        }
    }

    /// The files appearing in directory `location`, one split, listed every second.
    ///
    /// @param location path or URI accessible to the members running the stream
    /// @return a file source for the selected location
    public static FileStreamSource of(String location) {
        return new FileStreamSource(location, 1, true, Duration.ofSeconds(1), MAX_LINE_BYTES);
    }

    /// The same source, its files spread over `splits` splits by name.
    ///
    /// @param splits positive number of independent readers
    /// @return a source with the requested parallelism
    public FileStreamSource splits(int splits) {
        return new FileStreamSource(location, splits, watch, scanInterval, maxLineBytes);
    }

    /// {@return the same source, reading the files there when the stream starts, then ending}
    public FileStreamSource once() {
        return new FileStreamSource(location, splits, false, scanInterval, maxLineBytes);
    }

    /// The same source, listing the directory every `interval` while idle.
    ///
    /// @param interval delay between scans for new files
    /// @return a source with the new scan cadence
    public FileStreamSource scanInterval(Duration interval) {
        return new FileStreamSource(location, splits, watch, interval, maxLineBytes);
    }

    /// The same source, failing on a line longer than `bytes`.
    ///
    /// @param bytes maximum encoded length of an input line
    /// @return a source with the new limit per line
    public FileStreamSource maxLineBytes(int bytes) {
        return new FileStreamSource(location, splits, watch, scanInterval, bytes);
    }

    /** The files whose name hashes to {@code index}, out of {@code count}. */
    public record Share(String location, int index, int count) implements StreamSource.Split {
        @Override
        public String id() {
            return "files-" + index + "-of-" + count;
        }

        boolean owns(String name) {
            return Math.floorMod(name.hashCode(), count) == index;
        }
    }

    @Override
    public List<Share> splits(TaskContext task) {
        List<Share> shares = new ArrayList<>(splits);
        for (int i = 0; i < splits; i++) {
            shares.add(new Share(location, i, splits));
        }
        return shares;
    }

    @Override
    public Reader<String> open(Share split, byte[] position, TaskContext task) throws IOException {
        Path directory = path(split.location());
        FileReader reader = new FileReader(split, directory, MemberContext.of(task.legio()));
        if (position != null) {
            reader.restore(position);
        }
        return reader;
    }

    @Override
    public Set<Capability> requirements() {
        return requirements(location);
    }

    static Set<Capability> requirements(String location) {
        return location.regionMatches(true, 0, "legio:", 0, 6)
                ? Set.of(new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1))
                : Set.of();
    }

    @Override
    public String describe() {
        return "files of '" + location + "'";
    }

    /** {@code location} as a path: a URI with a scheme ({@code legio:}, {@code file:}), else a local path. */
    static Path path(String location) {
        if (location.matches("[a-zA-Z][a-zA-Z0-9+.-]+:.*")) {
            return Path.of(URI.create(location));
        }
        return Path.of(location);
    }

    /**
     * {@code name}, read back from a checkpoint, when it names a file directly in the directory: not
     * empty, no separator, not {@code .} or {@code ..}. A checkpoint is data: a name that would lead
     * elsewhere fails the restore.
     */
    static String fileName(String name) throws IOException {
        if (name.isEmpty()
                || name.equals(".")
                || name.equals("..")
                || name.indexOf('/') >= 0
                || name.indexOf('\\') >= 0
                || name.indexOf('\0') >= 0) {
            throw new IOException("A checkpoint names the file '" + name + "', outside its directory");
        }
        return name;
    }

    /** A name that holds data: not hidden behind a leading {@code .} or {@code _}. */
    static boolean visible(String name) {
        return !name.startsWith(".") && !name.startsWith("_");
    }

    /** Reads the files of one split, one after the other. */
    private final class FileReader implements Reader<String> {
        private final Share split;
        private final Path directory;
        private final MemberContext node;
        private final Set<String> finished = new TreeSet<>();
        private final Deque<String> pending = new ArrayDeque<>();
        private String current;
        private Lines lines;
        // Byte offset to keep when restoring while the directory is absent.
        private long resumeOffset;
        private boolean scanned;
        private long nextScan;

        FileReader(Share split, Path directory, MemberContext node) {
            this.split = split;
            this.directory = directory;
            this.node = node;
        }

        void restore(byte[] position) throws IOException {
            try (var in = new BoundedInput(position)) {
                String file = in.readUTF();
                if (!file.isEmpty()) {
                    fileName(file);
                }
                long offset = in.readLong();
                if (offset < 0) {
                    throw new IOException("A checkpoint at byte " + offset + " of " + file);
                }
                for (int n = in.readInt(); n > 0; n--) {
                    finished.add(fileName(in.readUTF()));
                }
                if (!file.isEmpty()) {
                    current = file;
                    lines = openAt(file, offset);
                    if (lines == null) {
                        // Only a successful directory scan can distinguish a deleted file from
                        // a temporarily missing directory.
                        resumeOffset = offset;
                    }
                }
            }
        }

        @Override
        public boolean poll(Duration maxWait, Emitter<String> out) throws IOException, InterruptedException {
            long deadline = node.clock().nanos() + maxWait.toNanos();
            int emitted = 0;
            while (emitted < BATCH) {
                if (lines == null && !openNext()) {
                    if (!watch && scanned) {
                        return emitted > 0;
                    }
                    if (emitted > 0) {
                        return true;
                    }
                    long now = node.clock().nanos();
                    long wait = Math.min(deadline - now, nextScan - now);
                    if (deadline - now <= 0) {
                        return true;
                    }
                    if (wait > 0) {
                        node.scheduler().sleep(Duration.ofNanos(wait));
                    }
                    continue;
                }
                String line = lines.next();
                if (line == null) {
                    lines.close();
                    lines = null;
                    finished.add(current);
                    current = null;
                    continue;
                }
                out.emit(line);
                emitted++;
            }
            return true;
        }

        /** Opens the next file to read, listing the directory when due; {@code false} when there is none. */
        private boolean openNext() throws IOException {
            while (true) {
                if (pending.isEmpty()) {
                    long now = node.clock().nanos();
                    if (scanned && (!watch || now - nextScan < 0)) {
                        return false;
                    }
                    scan();
                    scanned = true;
                    nextScan = now + scanInterval.toNanos();
                    if (lines != null) {
                        return true; // resumed the file named in the checkpoint
                    }
                    if (pending.isEmpty()) {
                        return false;
                    }
                }
                String file = pending.removeFirst();
                Lines opened = openAt(file, 0);
                if (opened != null) {
                    current = file;
                    lines = opened;
                    return true;
                }
            }
        }

        /** Lists the directory: the files of this split not read yet, oldest first. */
        private void scan() throws IOException {
            record Listed(String name, long modified) {}
            List<Listed> found = new ArrayList<>();
            Set<String> present = new HashSet<>();
            try (Stream<Path> listed = Files.list(directory)) {
                for (Path p : (Iterable<Path>) listed::iterator) {
                    String name = p.getFileName().toString();
                    if (!visible(name) || !split.owns(name)) {
                        continue;
                    }
                    BasicFileAttributes attributes;
                    try {
                        attributes = Files.readAttributes(p, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    } catch (NoSuchFileException gone) {
                        continue;
                    }
                    if (!attributes.isRegularFile()) {
                        continue;
                    }
                    present.add(name);
                    if (!finished.contains(name) && !name.equals(current)) {
                        found.add(new Listed(name, attributes.lastModifiedTime().toMillis()));
                    }
                }
            } catch (NoSuchFileException e) {
                LOG.log(System.Logger.Level.DEBUG, "Directory does not exist yet");
                return;
            }
            if (current != null) {
                if (present.contains(current)) {
                    lines = openAt(current, resumeOffset);
                    if (lines == null) {
                        return; // vanished after listing; check again on the next scan
                    }
                } else {
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "{0} was being read and is gone: its lines after byte {1} are lost",
                            directory.resolve(current),
                            resumeOffset);
                    current = null;
                }
                resumeOffset = 0;
            }
            finished.retainAll(present);
            found.sort(Comparator.comparingLong(Listed::modified).thenComparing(Listed::name));
            pending.clear();
            found.forEach(l -> pending.add(l.name()));
        }

        /** The lines of {@code file} from byte {@code offset}; {@code null} when the file is gone. */
        private Lines openAt(String file, long offset) throws IOException {
            SeekableByteChannel channel;
            try {
                channel = Files.newByteChannel(
                        directory.resolve(file), StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
            } catch (NoSuchFileException gone) {
                return null;
            }
            try {
                channel.position(offset);
                return new Lines(Channels.newInputStream(channel), offset, maxLineBytes);
            } catch (IOException | RuntimeException e) {
                channel.close();
                throw e;
            }
        }

        @Override
        public byte[] position() throws IOException {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                out.writeUTF(current == null ? "" : current);
                out.writeLong(lines == null ? resumeOffset : lines.offset());
                out.writeInt(finished.size());
                for (String name : finished) {
                    out.writeUTF(name);
                }
            }
            return bytes.toByteArray();
        }

        @Override
        public void close() throws IOException {
            if (lines != null) {
                lines.close();
                lines = null;
            }
        }
    }

    /** The UTF-8 lines of a stream, counting the bytes read. */
    static final class Lines implements AutoCloseable {
        private final InputStream in;
        private final int maxLineBytes;
        private final byte[] buffer = new byte[64 * 1024];
        private final ByteArrayOutputStream line = new ByteArrayOutputStream();
        private int start;
        private int end;
        private long offset;

        Lines(InputStream in, long offset, int maxLineBytes) {
            this.in = in;
            this.offset = offset;
            this.maxLineBytes = maxLineBytes;
        }

        /** The offset of the next line's first byte. */
        long offset() {
            return offset;
        }

        /**
         * The next line, without its end; {@code null} at the end of the stream.
         *
         * @throws IOException also when the line is longer than the limit
         */
        String next() throws IOException {
            line.reset();
            while (true) {
                if (start == end) {
                    int n = in.read(buffer);
                    if (n < 0) {
                        if (line.size() == 0) {
                            return null;
                        }
                        offset += line.size();
                        return text(line.size());
                    }
                    start = 0;
                    end = n;
                }
                int i = start;
                while (i < end && buffer[i] != '\n') {
                    i++;
                }
                line.write(buffer, start, i - start);
                // One byte more for a final \r, which is not part of the line.
                if (line.size() > (long) maxLineBytes + 1) {
                    throw new IOException("A line longer than " + maxLineBytes + " bytes at byte " + offset);
                }
                if (i < end) {
                    start = i + 1;
                    offset += line.size() + 1;
                    return text(line.size());
                }
                start = end;
            }
        }

        private String text(int length) {
            byte[] bytes = line.toByteArray();
            int n = length > 0 && bytes[length - 1] == '\r' ? length - 1 : length;
            return new String(bytes, 0, n, StandardCharsets.UTF_8);
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }
}
