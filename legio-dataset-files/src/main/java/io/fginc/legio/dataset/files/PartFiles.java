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
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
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
 * written} or {@code replaced}.
 *
 * <p><b>Overwriting.</b> {@link #prepare} only notes, in {@code .overwrites.<writeId>.<uuid>}, what the write may
 * replace: a reader sees the earlier files until every new one is written. {@link #finish}, once it
 * has the directory, puts {@code _SUCCESS} aside as a hidden {@code .earlier.<uuid>}, then removes the earlier
 * files, each through a hidden {@code .gone.<uuid>}, and only then leaves {@code .commit.<writeId>} and shows its own.
 * In between, the directory shows a part of one write, without {@code _SUCCESS}, and never files of both.
 * Anything that appeared since {@link #prepare} is refused, not replaced. Two writes at the same time in
 * one directory are not supported when one overwrites: one of them, or both, may fail.
 *
 * <p>Names starting with {@code .} or {@code _} are not data.
 */
public final class PartFiles {

    /** Most earlier writes a directory remembers. */
    static final int REMEMBERED = 1000;

    private static final String SUCCESS = "_SUCCESS";
    private static final String EARLIER = ".earlier.";
    private static final String OVERWRITES = ".overwrites.";
    private static final String GONE = ".gone.";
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
     * Creates {@code directory} if needed and announces write {@code writeId} there. When the directory
     * shows files of another write, they are refused, or stay until {@link #finish} replaces them if
     * {@code overwrite}. Called again for the same write, keeps what it has written so far, shown or not.
     *
     * @throws IOException when {@code overwrite} and a directory has the name of a file to replace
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
                overwriteLater(directory, now, write, others);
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

    /** Notes that the commit of {@code write} may replace {@code others}. */
    private static void overwriteLater(Path directory, Listing now, Write write, List<Path> others) throws IOException {
        for (Path p : others) {
            if (Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Only files can be overwritten, and this is a directory: " + p);
            }
        }
        List<String> names =
                others.stream().map(p -> p.getFileName().toString()).toList();
        if (!now.overwrites(write.id).containsAll(names)) {
            Files.writeString(
                    directory.resolve(OVERWRITES + write.id + "." + UUID.randomUUID()), String.join("\n", names));
        }
    }

    /**
     * Removes the files another write shows, after putting aside what the directory remembers. Leaves those of
     * {@code write}: another run of it may be showing them at the same time, under the same names.
     */
    private static void replace(Path directory, Write write, List<Path> others) throws IOException {
        Path success = directory.resolve(SUCCESS);
        if (others.contains(success)) {
            Path earlier = directory.resolve(EARLIER + UUID.randomUUID());
            if (moved(success, earlier) && remembered(earlier).containsKey(write.id)) {
                // Finished just before this move: give it back. Until then, no run cleans the directory.
                show(directory, earlier, success);
                return;
            }
        }
        Map<Path, Path> staged = new HashMap<>();
        for (int p = 0; p < write.partitions; p++) {
            staged.put(directory.resolve(name(p, write.extension)), written(directory, write.id, p, write.extension));
        }
        for (Path p : others) {
            if (staged.containsKey(p)) {
                if (!remove(directory, p, staged.get(p))) {
                    return;
                }
            } else if (!isMark(p) && !p.equals(success)) {
                Files.deleteIfExists(p);
            }
        }
        // The marks of the other commits go last: until then, that write is known to be cut short.
        for (Path p : others) {
            if (isMark(p)) {
                Files.deleteIfExists(p);
            }
        }
    }

    /**
     * Deletes {@code shown}, which has the name that {@code staged} will take.
     *
     * @return {@code false} when another run has already renamed {@code staged}: {@code shown} then stays
     */
    private static boolean remove(Path directory, Path shown, Path staged) throws IOException {
        Path gone = directory.resolve(GONE + UUID.randomUUID());
        try {
            Object ours = key(staged);
            if (moved(shown, gone)) {
                // Renamed just before this move, which then took it. Without keys, the name alone tells.
                if (ours == null ? !exists(staged) : ours.equals(key(gone))) {
                    show(directory, gone, shown);
                    return false;
                }
                Files.deleteIfExists(gone);
            }
            return true;
        } catch (NoSuchFileException e) {
            return false;
        }
    }

    /** What identifies a file whatever its name; {@code null} where the file system has nothing of the kind. */
    private static Object key(Path file) throws IOException {
        return Files.readAttributes(file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS)
                .fileKey();
    }

    /** Renames {@code from} to {@code to}; {@code false} when {@code from} is no longer there. */
    private static boolean moved(Path from, Path to) throws IOException {
        try {
            Files.move(from, to);
            return true;
        } catch (NoSuchFileException e) {
            return false;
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
     * Shows the {@code partitions} files of write {@code writeId} under their names, in place of those that
     * {@link #prepare} found if it was told to overwrite. Marks the write finished, and deletes the hidden
     * files left by failed attempts and by the other writes prepared before, which can no longer finish
     * here. Called again after a stop, does what is left; nothing once finished.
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
        if (!take(directory, write)) {
            return;
        }
        for (int p = 0; p < partitions; p++) {
            // Gone when another run finished the write, or when another write replaces this one.
            if (exists(directory.resolve(COMMIT + writeId))) {
                show(directory, written(directory, writeId, p, extension), directory.resolve(name(p, extension)));
            }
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
        if (!show(directory, success, directory.resolve(SUCCESS))
                && !finished(directory, Listing.of(directory), write)) {
            throw new IOException("Another write finished in " + directory + " during the commit of write " + writeId);
        }
        clean(directory, Listing.of(directory), write);
    }

    /**
     * Takes {@code directory} for {@code write}: its files, and no other's, can then be shown. Replaces those
     * the write may overwrite.
     *
     * @return {@code false} when another run of the write finished it meanwhile
     * @throws IOException when a partition has no file, when the directory shows files the write may not
     *     overwrite, or when another write may be taking it
     */
    private static boolean take(Path directory, Write write) throws IOException {
        // Of two writes here at the same time, at least one sees the file of the other. Each run deletes only
        // its own: another run of this write may go by what it saw.
        Path committing = directory.resolve(COMMITTING + write.id + "." + UUID.randomUUID());
        try {
            toReplace(directory, Listing.of(directory), write);
            Files.createFile(committing);
            Listing now = Listing.of(directory);
            if (finished(directory, now, write)) {
                Files.deleteIfExists(committing);
                return false;
            }
            List<Path> others = toReplace(directory, now, write);
            if (!others.isEmpty()) {
                replace(directory, write, others);
                // A write that came since gives up on seeing this one, unless it may replace it.
                now = Listing.of(directory);
                Set<Path> threats = now.threats(write);
                boolean shown = exists(directory.resolve(COMMIT + write.id));
                refuse(
                        directory,
                        write,
                        now.others(write).stream()
                                .filter(p -> isMark(p) ? threats.contains(p) : !shown)
                                .toList());
            }
        } catch (IOException refused) {
            Files.deleteIfExists(committing);
            if (finished(directory, Listing.of(directory), write)) {
                return false;
            }
            throw refused;
        }
        create(directory.resolve(COMMIT + write.id));
        return true;
    }

    /**
     * What another write shows in place of {@code write}, which may replace it; nothing once a run of
     * {@code write} has taken the directory.
     *
     * @throws IOException when a partition has no file, or when something else is in the way
     */
    private static List<Path> toReplace(Path directory, Listing now, Write write) throws IOException {
        Path commit = directory.resolve(COMMIT + write.id);
        for (int p = 0; p < write.partitions; p++) {
            // In this order: a file goes from the first name to the second.
            if (!exists(written(directory, write.id, p, write.extension))
                    && !(exists(commit) && exists(directory.resolve(name(p, write.extension))))) {
                throw new IOException("Partition " + p + " of write " + write.id + " has no file in " + directory);
            }
        }
        if (exists(commit)) {
            // This run goes on with a commit cut short, which another write may be about to replace.
            refuse(directory, write, now.threats(write));
            return List.of();
        }
        List<Path> others = now.others(write);
        Set<String> known = now.overwrites(write.id);
        refuse(
                directory,
                write,
                others.stream()
                        .filter(p -> !known.contains(p.getFileName().toString()))
                        .toList());
        return others;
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
            clean(directory, now, write);
        }
        return true;
    }

    /** Refuses to go on when there is anything in {@code others}, which is in the way of {@code write}. */
    private static void refuse(Path directory, Write write, Collection<Path> others) throws IOException {
        if (!others.isEmpty()) {
            throw new FileAlreadyExistsException(
                    directory.toString(),
                    others.iterator().next().toString(),
                    "taken by another write than " + write.id + ", or holds its files");
        }
    }

    /**
     * Renames {@code hidden} to {@code shown}, unless an earlier or simultaneous commit of the same write did:
     * {@code hidden} is then deleted.
     */
    private static boolean show(Path directory, Path hidden, Path shown) throws IOException {
        try {
            Files.move(hidden, shown);
            return true;
        } catch (NoSuchFileException e) {
            return false;
        } catch (FileAlreadyExistsException e) {
            // A file renamed while others look at it may still seem to be there: only the listing tells.
            if (!list(directory).contains(shown)) {
                Files.move(hidden, shown, StandardCopyOption.REPLACE_EXISTING);
                return true;
            }
            Files.deleteIfExists(hidden);
            return false;
        }
    }

    /**
     * Deletes the working files of a directory where {@code write} is finished: no write prepared before can go
     * on. Keeps those of the writes prepared since, which may replace it.
     */
    private static void clean(Path directory, Listing now, Write write) throws IOException {
        // A file that is missing may be a hidden one, which another run of this write is about to give back.
        Set<Path> there = new HashSet<>(list(directory));
        if (!there.contains(directory.resolve(SUCCESS))) {
            return;
        }
        for (int p = 0; p < write.partitions; p++) {
            if (!there.contains(directory.resolve(name(p, write.extension)))) {
                return;
            }
        }
        Set<String> underWay = now.claims.stream()
                .map(Write::id)
                .filter(id -> !now.memory.containsKey(id))
                .collect(Collectors.toSet());
        List<Path> left = now.files.stream()
                .filter(p -> isWorking(p) && !underWay.contains(owner(p)))
                .toList();
        for (Path p : left) {
            if (!isMark(p)) {
                Files.deleteIfExists(p);
            }
        }
        for (Path p : left) {
            if (isMark(p)) {
                Files.deleteIfExists(p);
            }
        }
    }

    /** Whether {@code p} is a hidden file of a write under way. */
    private static boolean isWorking(Path p) {
        String name = p.getFileName().toString();
        return !owner(p).isEmpty()
                || name.startsWith(EARLIER)
                || name.startsWith(GONE)
                || (name.startsWith(SUCCESS + ".") && name.endsWith(".tmp"));
    }

    /** The id of the write that made hidden file {@code p}; empty when its name does not tell. */
    private static String owner(Path p) {
        String name = p.getFileName().toString();
        Matcher staged = STAGED.matcher(name);
        if (staged.matches()) {
            return staged.group(2);
        }
        Matcher claim = CLAIM.matcher(name);
        if (claim.matches()) {
            return claim.group(1);
        }
        return isMark(p) || name.startsWith(OVERWRITES) ? name.split("\\.", 4)[2] : "";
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
        lines(file).forEach(line -> {
            Matcher m = LINE.matcher(line);
            if (m.matches()) {
                Write write = new Write(m.group(1), Integer.parseInt(m.group(2)), m.group(3));
                writes.putIfAbsent(write.id, new Finished(write, m.group(4).equals("written")));
            }
        });
        return writes;
    }

    /** The lines of {@code file}; none when it is missing. */
    private static List<String> lines(Path file) throws IOException {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            return List.of();
        }
        try {
            return new String(Files.readAllBytes(file), StandardCharsets.UTF_8)
                    .lines()
                    .toList();
        } catch (NoSuchFileException e) {
            return List.of(); // put aside or deleted meanwhile by another write
        }
    }

    /**
     * What a directory says of its writes.
     *
     * @param files      its files
     * @param claims     the writes announced by {@link #prepare}
     * @param commits    the ids of the writes that took the directory to show their files
     * @param overwrites what each write may replace, by id: the names {@link #prepare} saw
     * @param shownWrite the finished write whose files the directory shows; {@code null} if none is known
     * @param memory     the finished and refused writes, by id, latest first
     */
    private record Listing(
            List<Path> files,
            Set<Write> claims,
            Set<String> commits,
            Map<String, Set<String>> overwrites,
            Finished shownWrite,
            Map<String, Finished> memory) {

        static Listing of(Path directory) throws IOException {
            List<Path> files = list(directory);
            Set<Write> claims = new LinkedHashSet<>();
            Set<String> commits = new LinkedHashSet<>();
            Map<String, Set<String>> overwrites = new HashMap<>();
            Path success = directory.resolve(SUCCESS);
            Map<String, Finished> memory = remembered(success);
            if (!memory.isEmpty()
                    && !files.contains(success)
                    && !list(directory).contains(success)) {
                memory.clear(); // put aside: it may still be read for a while under its former name
            }
            Finished shownWrite =
                    memory.isEmpty() ? null : memory.values().iterator().next();
            for (Path p : files) {
                String name = p.getFileName().toString();
                Matcher m = CLAIM.matcher(name);
                if (m.matches()) {
                    claims.add(new Write(m.group(1), Integer.parseInt(m.group(3)), m.group(2)));
                } else if (name.startsWith(COMMIT)) {
                    commits.add(name.substring(COMMIT.length()));
                } else if (name.startsWith(OVERWRITES)) {
                    overwrites.computeIfAbsent(owner(p), id -> new HashSet<>()).addAll(lines(p));
                } else if (name.startsWith(EARLIER)) {
                    remembered(p).forEach(memory::putIfAbsent);
                }
            }
            return new Listing(files, claims, commits, overwrites, shownWrite, memory);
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
                            String id = owner(p);
                            return !id.equals(write.id) && !memory.containsKey(id);
                        }
                        return (name.startsWith("part-") && name.endsWith(write.extension)) || name.equals(SUCCESS);
                    })
                    .toList();
        }

        /** The names of what {@code id} may replace. */
        Set<String> overwrites(String id) {
            return overwrites.getOrDefault(id, Set.of());
        }

        /** The marks of the writes that may replace {@code write} as soon as its commit starts. */
        Set<Path> threats(Write write) {
            return others(write).stream()
                    .filter(p -> isMark(p)
                            && overwrites(owner(p)).stream()
                                    .anyMatch(name -> name.equals(COMMIT + write.id)
                                            || name.startsWith(COMMITTING + write.id + ".")))
                    .collect(Collectors.toSet());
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
