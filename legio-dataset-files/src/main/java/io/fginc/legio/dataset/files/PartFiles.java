package io.fginc.legio.dataset.files;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Files of a dataset in a directory: where a location points, which files a source reads, and how
 * a sink commits one file per partition, once, even when the whole write is run again.
 *
 * <p><b>One partition.</b> A write has an id. Its task for partition {@code p} writes a hidden
 * temporary file, then renames it to the partition's hidden file of that write,
 * {@code .part-0000p<extension>.<writeId>}, only if that name is free: a second attempt at the same
 * partition finds it taken and drops its own file. A late task only ever makes hidden files under
 * its own write's id: it never takes a partition of another write, and it never shows a file.
 *
 * <p><b>The whole write.</b> {@link #prepare} leaves an empty {@code .write.<writeId><extension>.<partitions>}:
 * what this id writes here. {@link #finish} first takes the directory, in two empty files. Each run
 * leaves its own {@code .committing.<writeId>.<uuid>}, then looks around. If another write is there too, it
 * withdraws that file and refuses; else it leaves {@code .commit.<writeId>}, which no run withdraws: of two
 * writes, at most one gets there. It then renames each hidden file to {@code part-0000p<extension>}, and writes
 * {@code _SUCCESS}, in one rename. From then on the write is finished. Every step says in the
 * directory what it did, so each method can be called again with the same arguments after a stop
 * at any point: it goes on from there, and does nothing once the write is finished.
 *
 * <p><b>Other writes.</b> A directory shows the files of one write. The first to finish keeps it: the
 * writes prepared meanwhile are refused, now and when run again, and their hidden files deleted. The
 * lines of {@code _SUCCESS} are the memory of the directory, latest first: the write whose files it
 * shows, then the {@value #REMEMBERED} at most before it, each {@code <id> <partitions> <extension>
 * written} or {@code replaced}. While the files of a finished write are being replaced, its
 * {@code _SUCCESS} is a hidden {@code .earlier.<uuid>}. Two writes at the same time in one directory
 * are not supported when one {@linkplain #prepare overwrites}: one of them may fail.
 *
 * <p>Names starting with {@code .} or {@code _} are not data.
 */
public final class PartFiles {

    /** Most earlier writes a directory remembers. */
    static final int REMEMBERED = 1000;

    private static final String SUCCESS = "_SUCCESS";
    private static final String EARLIER = ".earlier.";
    private static final String COMMITTING = ".committing.";
    private static final String COMMIT = ".commit.";
    private static final String ID = "([A-Za-z0-9_-]{1,128})";
    private static final String SUFFIX = "(\\.[A-Za-z0-9]+)";
    private static final Pattern WRITE_ID = Pattern.compile(ID);
    private static final Pattern CLAIM = Pattern.compile("\\.write\\." + ID + SUFFIX + "\\.(\\d{1,9})");
    private static final Pattern STAGED =
            Pattern.compile("\\.part-\\d+" + SUFFIX + "\\." + ID + "(\\.[0-9a-f-]+\\.tmp)?");
    private static final Pattern LINE = Pattern.compile(ID + " (\\d{1,9}) " + SUFFIX + " (written|replaced)");

    private PartFiles() {}

    /** {@code location} as a path: a URI with a scheme ({@code legio:}, {@code file:}), else a local path. */
    public static Path path(String location) {
        if (location.matches("[a-zA-Z][a-zA-Z0-9+.-]+:.*")) {
            return Path.of(URI.create(location));
        }
        return Path.of(location);
    }

    /**
     * The data files of {@code location}: itself when a file, else its visible regular files ending
     * with {@code extension}, by name. A symbolic link in the directory is not followed. The order is the same
     * on every system, upper case before lower case: a partition is the same file wherever a write runs again.
     */
    public static List<Path> files(Path location, String extension) throws IOException {
        if (!Files.isDirectory(location)) {
            if (!Files.exists(location)) {
                throw new IOException("No such file or directory: " + location);
            }
            return List.of(location);
        }
        try (Stream<Path> listed = Files.list(location)) {
            return listed.filter(p -> visible(p) && p.getFileName().toString().endsWith(extension))
                    .filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .toList();
        }
    }

    /** The name of partition {@code partition}'s file. */
    private static String name(int partition, String extension) {
        return String.format("part-%05d%s", partition, extension);
    }

    /**
     * Creates {@code directory} if needed and announces write {@code writeId} there. Makes sure the
     * directory shows no file of another write: deleted when {@code overwrite}, refused otherwise.
     * Called again for the same write, keeps what it has written so far, shown or not.
     *
     * @throws IllegalStateException when the directory shows the files of another write and
     *     {@code overwrite} is false; when {@code writeId} was prepared here with another number of
     *     partitions or another extension; when another write finished here since it was prepared
     */
    public static void prepare(Path directory, String writeId, int partitions, String extension, boolean overwrite)
            throws IOException {
        Write write = new Write(checked(writeId), partitions, extension);
        Files.createDirectories(directory);
        Listing now = Listing.of(directory);
        if (now.finished(write)) {
            return;
        }
        now.sameAsPrepared(write);
        if (!now.commits.contains(writeId) && !now.others(write).isEmpty()) {
            // Files listed before their mark may be those of another run of this write: look again.
            now = Listing.of(directory);
            if (now.finished(write)) {
                return;
            }
            List<Path> others = now.others(write);
            if (!now.commits.contains(writeId) && !others.isEmpty()) {
                if (!overwrite) {
                    throw new IllegalStateException(directory + " already holds " + others.size()
                            + " files of an earlier write: choose another directory, or overwrite");
                }
                replace(directory, others);
            }
        }
        Path claim = claim(directory, write);
        boolean created = create(claim);
        // Two callers may announce the same id for different things at the same time: at least one sees it.
        try {
            Listing.of(directory).sameAsPrepared(write);
        } catch (IllegalStateException e) {
            if (created) {
                Files.deleteIfExists(claim);
            }
            throw e;
        }
    }

    /** Deletes the files another write shows, after putting aside what the directory remembers. */
    private static void replace(Path directory, List<Path> others) throws IOException {
        Path success = directory.resolve(SUCCESS);
        if (others.contains(success)) {
            Files.move(success, directory.resolve(EARLIER + UUID.randomUUID()));
        }
        // The marks of the other commits go last: until then, that write is known to be cut short.
        for (Path p : others) {
            if (!isMark(p)) {
                Files.deleteIfExists(p);
            }
        }
        for (Path p : others) {
            if (isMark(p)) {
                Files.deleteIfExists(p);
            }
        }
    }

    /**
     * Whether {@code partition} of write {@code writeId} has its file: hidden, shown by a commit cut
     * short, or part of a finished write. An attempt then has nothing to write.
     */
    public static boolean isWritten(Path directory, String writeId, int partition, String extension)
            throws IOException {
        return exists(written(directory, writeId, partition, extension))
                || (exists(directory.resolve(name(partition, extension)))
                        && exists(directory.resolve(COMMIT + writeId)))
                || remembered(directory.resolve(SUCCESS)).containsKey(writeId);
    }

    /** The hidden file of {@code partition} of write {@code writeId}, until the commit shows it. */
    public static Path written(Path directory, String writeId, int partition, String extension) {
        return directory.resolve("." + name(partition, extension) + "." + checked(writeId));
    }

    /** A new hidden file in {@code directory} for an attempt at {@code partition} of write {@code writeId}. */
    public static Path temporary(Path directory, String writeId, int partition, String extension) {
        return directory.resolve(
                "." + name(partition, extension) + "." + checked(writeId) + "." + UUID.randomUUID() + ".tmp");
    }

    /**
     * Renames {@code temporary} to {@code target} if no attempt did it first.
     *
     * @return {@code false} when {@code target} was already there: {@code temporary} is then deleted
     */
    public static boolean commit(Path temporary, Path target) throws IOException {
        try {
            Files.move(temporary, target);
            return true;
        } catch (FileAlreadyExistsException e) {
            Files.deleteIfExists(temporary);
            return false;
        }
    }

    /**
     * Shows the {@code partitions} files of write {@code writeId} under their names, marks the write
     * finished, and deletes the hidden files left by failed attempts and by the other writes, which can
     * no longer finish here. Called again after a stop, does what is left; nothing once finished.
     *
     * @throws IOException when a partition of the write has no file, when the write was not prepared
     *     with these arguments, or when the directory shows the files of another write
     */
    public static void finish(Path directory, String writeId, int partitions, String extension) throws IOException {
        Write write = new Write(checked(writeId), partitions, extension);
        Listing now = Listing.of(directory);
        if (finished(directory, now, write)) {
            return;
        }
        if (!now.claims.contains(write)) {
            throw new IOException("Write " + writeId + " of " + partitions + " " + extension
                    + " partitions was not prepared in " + directory);
        }
        for (int p = 0; p < partitions; p++) {
            // In this order: a file goes from the first name to the second.
            if (!exists(written(directory, writeId, p, extension))
                    && !(now.commits.contains(writeId) && exists(directory.resolve(name(p, extension))))) {
                if (finished(directory, Listing.of(directory), write)) {
                    return;
                }
                throw new IOException("Partition " + p + " of write " + writeId + " has no file in " + directory);
            }
        }
        if (!now.commits.contains(writeId) && !take(directory, write)) {
            return;
        }
        for (int p = 0; p < partitions; p++) {
            show(written(directory, writeId, p, extension), directory.resolve(name(p, extension)));
        }
        now = Listing.of(directory);
        if (finished(directory, now, write)) {
            return;
        }
        if (!now.commits.contains(writeId)) {
            throw new IOException(
                    "Another write replaced write " + writeId + " in " + directory + " during its commit");
        }
        for (int p = 0; p < partitions; p++) {
            if (!now.files.contains(directory.resolve(name(p, extension)))) {
                throw new IOException("Partition " + p + " of write " + writeId + " left " + directory
                        + " during its commit: run the write again");
            }
        }
        Path success = directory.resolve(SUCCESS + "." + UUID.randomUUID() + ".tmp");
        Files.writeString(success, now.memory(write));
        if (!commit(success, directory.resolve(SUCCESS)) && !finished(directory, Listing.of(directory), write)) {
            throw new IOException("Another write finished in " + directory + " during the commit of write " + writeId);
        }
        clean(directory);
    }

    /**
     * Takes {@code directory} for {@code write}: its files, and no other's, can then be shown.
     *
     * @return {@code false} when another run of the write finished it meanwhile
     * @throws IOException when the directory shows the files of another write, or another write may be taking it
     */
    private static boolean take(Path directory, Write write) throws IOException {
        Path commit = directory.resolve(COMMIT + write.id);
        // Of two writes here at the same time, at least one sees the file of the other. Each run deletes only
        // its own: another run of this write may go by what it saw.
        Path committing = directory.resolve(COMMITTING + write.id + "." + UUID.randomUUID());
        try {
            refuseOthers(directory, Listing.of(directory), write, commit);
            Files.createFile(committing);
            refuseOthers(directory, Listing.of(directory), write, commit);
        } catch (FileAlreadyExistsException refused) {
            Files.deleteIfExists(committing);
            if (finished(directory, Listing.of(directory), write)) {
                return false;
            }
            throw refused;
        }
        create(commit);
        return true;
    }

    /** Whether {@code write} is finished here; deletes what its commit, stopped after that, may have left. */
    private static boolean finished(Path directory, Listing now, Write write) throws IOException {
        try {
            if (!now.finished(write)) {
                return false;
            }
        } catch (IllegalStateException e) {
            throw new IOException(e.getMessage(), e);
        }
        if (now.memory.get(write.id).equals(now.shownWrite)) {
            clean(directory);
        }
        return true;
    }

    /** Refuses what {@code now} shows of other writes, unless another run of this one has taken the directory. */
    private static void refuseOthers(Path directory, Listing now, Write write, Path commit) throws IOException {
        List<Path> others = now.others(write);
        if (!others.isEmpty() && !exists(commit)) {
            throw new FileAlreadyExistsException(
                    directory.toString(),
                    others.getFirst().toString(),
                    "taken by another write than " + write.id + ", or holds its files");
        }
    }

    /** Renames {@code written} to {@code shown}, unless an earlier or simultaneous commit of the same write did. */
    private static void show(Path written, Path shown) throws IOException {
        if (!exists(shown)) {
            try {
                Files.move(written, shown);
                return;
            } catch (NoSuchFileException | FileAlreadyExistsException e) {
                if (!exists(shown)) {
                    throw e;
                }
            }
        }
        Files.deleteIfExists(written);
    }

    /** Deletes the working files of a directory whose write is finished: no write prepared there can go on. */
    private static void clean(Path directory) throws IOException {
        for (Path p : list(directory)) {
            String name = p.getFileName().toString();
            if (STAGED.matcher(name).matches()
                    || CLAIM.matcher(name).matches()
                    || name.startsWith(EARLIER)
                    || (name.startsWith(SUCCESS + ".") && name.endsWith(".tmp"))) {
                Files.deleteIfExists(p);
            }
        }
        for (Path p : list(directory)) {
            if (isMark(p)) {
                Files.deleteIfExists(p);
            }
        }
    }

    /** Whether {@code p} says that a write takes, or took, the directory. */
    private static boolean isMark(Path p) {
        String name = p.getFileName().toString();
        return name.startsWith(COMMIT) || name.startsWith(COMMITTING);
    }

    private static Path claim(Path directory, Write write) {
        return directory.resolve(".write." + write.id + write.extension + "." + write.partitions);
    }

    /** Creates an empty file; {@code false} when an earlier or simultaneous run of the same write did. */
    private static boolean create(Path file) throws IOException {
        try {
            Files.createFile(file);
            return true;
        } catch (FileAlreadyExistsException e) {
            return false;
        }
    }

    private static boolean exists(Path p) {
        return Files.exists(p, LinkOption.NOFOLLOW_LINKS);
    }

    private static List<Path> list(Path directory) throws IOException {
        try (Stream<Path> listed = Files.list(directory)) {
            return listed.toList();
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    /** What an id writes in a directory. */
    private record Write(String id, int partitions, String extension) {}

    /** A write a directory remembers: its files were shown, or another write finished before it. */
    private record Finished(Write write, boolean written) {}

    /** The writes {@code file} lists, by id, latest first; none when it is missing or was not made by a commit here. */
    private static Map<String, Finished> remembered(Path file) throws IOException {
        Map<String, Finished> writes = new LinkedHashMap<>();
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            return writes;
        }
        String text;
        try {
            text = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
        } catch (NoSuchFileException e) {
            return writes; // put aside meanwhile by an overwriting write
        }
        text.lines().forEach(line -> {
            Matcher m = LINE.matcher(line);
            if (m.matches()) {
                Write write = new Write(m.group(1), Integer.parseInt(m.group(2)), m.group(3));
                writes.putIfAbsent(write.id, new Finished(write, m.group(4).equals("written")));
            }
        });
        return writes;
    }

    /**
     * What a directory says of its writes.
     *
     * @param files      its files
     * @param claims     the writes announced by {@link #prepare}
     * @param commits    the ids of the writes that took the directory to show their files
     * @param shownWrite the finished write whose files the directory shows; {@code null} if none is known
     * @param memory     the finished and refused writes, by id, latest first
     */
    private record Listing(
            List<Path> files,
            Set<Write> claims,
            Set<String> commits,
            Finished shownWrite,
            Map<String, Finished> memory) {

        static Listing of(Path directory) throws IOException {
            List<Path> files = list(directory);
            Set<Write> claims = new LinkedHashSet<>();
            Set<String> commits = new LinkedHashSet<>();
            Map<String, Finished> memory = remembered(directory.resolve(SUCCESS));
            Finished shownWrite =
                    memory.isEmpty() ? null : memory.values().iterator().next();
            for (Path p : files) {
                String name = p.getFileName().toString();
                Matcher m = CLAIM.matcher(name);
                if (m.matches()) {
                    claims.add(new Write(m.group(1), Integer.parseInt(m.group(3)), m.group(2)));
                } else if (name.startsWith(COMMIT)) {
                    commits.add(name.substring(COMMIT.length()));
                } else if (name.startsWith(EARLIER)) {
                    remembered(p).forEach(memory::putIfAbsent);
                }
            }
            return new Listing(files, claims, commits, shownWrite, memory);
        }

        /**
         * Whether {@code write} is finished here, even if another one replaced its files since.
         *
         * @throws IllegalStateException when its id finished as something else, or another write finished first
         */
        boolean finished(Write write) {
            Finished done = memory.get(write.id);
            if (done == null) {
                return false;
            }
            same(write, done.write);
            if (!done.written) {
                throw new IllegalStateException(
                        "Another write finished in this directory before write " + write.id + ": give it a new id");
            }
            return true;
        }

        /** @throws IllegalStateException when the id of {@code write} was announced here for something else */
        void sameAsPrepared(Write write) {
            for (Write claim : claims) {
                if (claim.id.equals(write.id)) {
                    same(write, claim);
                }
            }
        }

        private static void same(Write write, Write known) {
            if (!known.equals(write)) {
                throw new IllegalStateException("Write " + write.id + " has " + known.partitions + " " + known.extension
                        + " partitions in this directory, not " + write.partitions + " " + write.extension
                        + ": an id names one export");
            }
        }

        /** The files shown by other writes than {@code write}, which has not taken the directory, and their marks. */
        List<Path> others(Write write) {
            return files.stream()
                    .filter(p -> {
                        String name = p.getFileName().toString();
                        if (isMark(p)) {
                            String id = name.split("\\.", 4)[2];
                            return !id.equals(write.id) && !memory.containsKey(id);
                        }
                        return (name.startsWith("part-") && name.endsWith(write.extension)) || name.equals(SUCCESS);
                    })
                    .toList();
        }

        /** The lines of {@code _SUCCESS} once {@code write} is finished: the writes prepared meanwhile are refused. */
        String memory(Write write) {
            Map<String, Finished> next = new LinkedHashMap<>();
            next.put(write.id, new Finished(write, true));
            claims.forEach(
                    claim -> next.putIfAbsent(claim.id, memory.getOrDefault(claim.id, new Finished(claim, false))));
            memory.forEach(next::putIfAbsent);
            StringBuilder text = new StringBuilder();
            next.values().stream()
                    .limit(REMEMBERED + 1L)
                    .forEach(f -> text.append(f.write.id)
                            .append(' ')
                            .append(f.write.partitions)
                            .append(' ')
                            .append(f.write.extension)
                            .append(f.written ? " written\n" : " replaced\n"));
            return text.toString();
        }
    }

    /** {@code writeId}, when it can be part of a file name. */
    private static String checked(String writeId) {
        if (!WRITE_ID.matcher(writeId).matches()) {
            throw new IllegalArgumentException("A write id of letters, digits, - and _: " + writeId);
        }
        return writeId;
    }

    private static boolean visible(Path p) {
        String name = p.getFileName().toString();
        return !name.startsWith(".") && !name.startsWith("_");
    }
}
